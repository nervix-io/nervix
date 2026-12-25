//! One emitter's task: the loop that receives its input and decides when it publishes.
//!
//! Layer: data plane.
//! - **Owns.** Spawning an emitter task from its execution plan, the loop that handles its commands,
//!   force flushes, wakes and input batches, resolving each input batch's materialized state,
//!   filters, ordering groups and HTTP request fields, the host context its connector reports
//!   through, the emitter's failure semantics, and what its drop releases.
//! - **Depends on.** The emitter's execution and emitter start plans and compiled programs, the relay interaction that
//!   delivers its input, its buffer, retry schedule and publishing, and the node's metrics, events,
//!   error arms and batch failure reports.
//! - **Must not know.** Which emitter crate the emitter publishes through, how its records are
//!   encoded or mapped, or how the registry validated it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "emitter task installation binds retained handles before executing its recurring \
                  body"
    )
)]

use error_stack::{AttachmentKind, FrameKind, ResultExt as _};
use nervix_connector::{
    ClientConfigError, EmitterFinish, EmitterFinishError, EmitterHost, EntityVerificationError,
    HostServiceError, MissingExternalEntity, PooledClient, PooledClientLease,
    measure_client_capacity_wait,
    physical_time::{PhysicalDeadline, actual_utc_now},
};
use nervix_models::{DiscardedWorkKind, ExternalErrorCode};
use nervix_primitives::sync::CancellationToken;

use super::{
    emitter_publishing::{EmitterPublishAttemptKind, EmitterStopDrainOutcome},
    emitter_retry::{EmitterBufferedKeepalive, EmitterGiveUp, GivenUpWork},
    emitter_task::batch_programs::OrderedEmitterInput,
    required_wait_queue::{RequiredWaitQueue, RequiredWaitResolution},
    *,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the emitter command protocol retains four control requests independently of \
                  record buffering"
    )
)]
const EMITTER_COMMAND_CAPACITY: usize = 4;

mod batch_programs;
pub(super) mod cut_report;
mod host_services;

pub(in crate::runtime) struct EmitterTask;

/// What an emitter connector needs to publish one emitter's output. The staging directory and the
/// event bus are read through `runtime` rather than copied in beside it, so the context carries
/// one handle to node state instead of a second view of the same values.
#[derive(Clone)]
pub(in crate::runtime) struct EmitterConnectorContext {
    /// Schedule application also owns and replaces this routing publication.
    pub(super) routing: SharedDomainRouting,
    /// Metric replication independently retains the marked state.
    pub(super) metrics_dirty: BranchMetricsMark,
    /// The status registry retains this owner for DESCRIBE and drain observations.
    pub(super) status: Arc<task_status::TaskStatus<EmitterRetryStatus>>,
    /// Cold observers retain this exact task's readiness, separately from pending-work errors.
    pub(super) readiness: Arc<AtomicBool>,
    /// Drain observers retain the registered counter independently of this context.
    pub(super) confirmation_waits: Arc<crate::runtime_drain_count::DrainCount>,
    /// The process-local metric store independently retains these children for inspection.
    pub(super) interactions: EmitterInteractionMetrics,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) emitter: EmitterName,
    /// The unit of the emitter this task runs: its `Single` unit, or one of its instances.
    pub(super) unit: Unit,
    pub(super) udfs: Option<UdfExecutor>,
    /// The bound clock that resolves this emitter's explicit `FLUSH EACH` and `COMMIT EACH`
    /// cadences. Publish attempts, retry backoff, acknowledgement keepalive and stop deadlines
    /// stay on the monotonic clock and never read it.
    pub(super) clock: DomainClock,
    /// The node's installed remote acknowledgement timing, kept from the task's start. Every beat
    /// that keeps the emitter's held acknowledgements alive reads its committed alive interval
    /// here once that work waits.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
    /// Cancelled once this emitter's task has ended, which the host handle hands the emitter's
    /// connector. The task holds the guard that cancels it; every clone of this context only
    /// observes it.
    pub(super) task_end: CancellationToken,
    /// A terminal client failure ends transport work at its owning task.
    pub(super) client_stop: nervix_connector::ClientReceiveStop,
    /// Whether the domain's teardown asks this emitter what it still holds at its end, and the
    /// answer. The task's handle holds it too, and reads the answer once the task has ended.
    pub(super) cut_report: Arc<cut_report::EmitterCutReport>,
    /// What the host does with the records a transfer that broke had already written, as the
    /// emitter's `ON LOST IN FLIGHT` declares it; absent where no transfer can break partway.
    pub(super) lost_in_flight: Option<nervix_models::LostInFlightAction>,
}

impl EmitterConnectorContext {
    /// The key of this exact emitter unit in the node's emitter registries.
    pub(super) fn registry_key(&self) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                self.domain.clone(),
                ModelKind::Emitter,
                self.emitter.clone(),
            ),
            self.unit,
        )
    }
}

struct EmitterBatchContext<'a> {
    error_routing: &'a SharedDomainRouting,
    metrics_dirty: &'a BranchMetricsMark,
    runtime: &'a Runtime,
    routing: &'a mut DomainRoutingCache,
    /// Bound once with the task, so resolving a batch's materialized dependencies never re-binds
    /// the domain's execution.
    domain_clock: &'a DomainClock,
    domain: &'a DomainName,
    emitter: &'a EmitterName,
    node: &'a ModelName,
    output_metrics: &'a EmitterOutputMetrics,
    interactions: &'a EmitterInteractionMetrics,
    /// Whether the domain's teardown keeps the emitter's failures from its error arms, and where
    /// their rows are counted then.
    cut_report: &'a cut_report::EmitterCutReport,
    /// Whether handling an error with the emitter's arms can read the row it names.
    error_arms_read_rows: bool,
    source_filters: &'a HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    filter_map: Option<&'a CompiledEmitterFilterMapProgram>,
    ordering_group: Option<&'a CompiledOrderingGroup>,
    /// The envelope the emitter evaluates for every record its route keeps, absent where it writes
    /// none.
    envelope: Option<&'a CompiledEnvelope>,
    /// Whether the emitter publishes its records without a body, as `WITHOUT BODY` declares.
    without_body: bool,
    materialized_state: &'a [nervix_models::MaterializedStateDependency],
    /// The emitter task's kept remote acknowledgement timing, which every program it runs over a
    /// batch reports the batch's acknowledgements alive by while it waits.
    remote_ack_timing: &'a SharedRemoteAckTiming,
    /// The drop of the emitter, for the rows this context has in hand: those the emitter took from
    /// its relays and neither buffered nor answered yet, and those it took back from its buffer to
    /// offer to its error arms. Every wait for required state, a program or an error arm ends at
    /// it.
    node_drop: NodeDrop,
    /// How many batches those rows are in. The count outlives a step the domain's teardown cuts
    /// at one of its waits, so the emitter can say what the step still held.
    in_hand: u64,
}

enum EmitterOutputMetrics {
    Relay(BatchMetricsHandle),
    WithoutRelay(MessageMetricsHandle),
}

impl EmitterOutputMetrics {
    fn observe(&self, report: &PublishReport) {
        match self {
            Self::Relay(metrics) => {
                metrics.observe(report.messages, report.bytes, Some(report.domain_timestamp))
            }
            Self::WithoutRelay(metrics) => {
                metrics.observe(report.messages, report.bytes, Some(report.domain_timestamp))
            }
        }
    }
}

/// A source batch whose node-wide materialized dependencies are resolved.
///
/// The dependencies are read once for the batch, so the snapshot and the execution time travel
/// with it and every emitter program for it reads exactly the same state.
struct ResolvedEmitterInput {
    batch: RelayRecordBatch,
    materialized_values: HashMap<String, RuntimeValue>,
    execution_now: Timestamp,
}

pub(in crate::runtime) type EmitterRuntimeResult<T> = Result<T, Report<EmitterRuntimeError>>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(in crate::runtime) enum EmitterRuntimeError {
    #[error("invalid emitter connector configuration")]
    InvalidConnectorConfig,
    #[error("the emitter's destination cannot accept the write as it is configured")]
    DestinationMisconfigured,
    #[error("failed to initialize emitter connector")]
    InitializeConnector,
    #[error("failed to resume emitter connector")]
    ResumeConnector,
    #[error("the emitter connector's external configuration prevents resuming it")]
    ResumeMisconfigured,
    #[error("emitter transport is waiting for readiness")]
    ConnectorWaiting,
    #[error("failed to close emitter connector")]
    CloseConnector,
    #[error("emitter connector client is not initialized")]
    ConnectorNotInitialized,
    #[error("emitter flush policy is not initialized")]
    FlushPolicyNotInitialized,
    #[error("emitter header count {header_count} does not match row count {row_count}")]
    HeaderCountMismatch {
        header_count: usize,
        row_count: usize,
    },
    #[error("emitter ordering group count {group_count} does not match row count {row_count}")]
    OrderingGroupCountMismatch {
        group_count: usize,
        row_count: usize,
    },
    #[error("emitter route kept source row {row} outside the {row_count} rows it has groups for")]
    OrderingGroupRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter source row count {source_rows} does not match row count {row_count}")]
    SourceRowCountMismatch {
        source_rows: usize,
        row_count: usize,
    },
    #[error("emitter batch row {row} has no source row")]
    MissingSourceRow { row: usize },
    #[error("failed to select the ordering groups of the rows an emitter route kept")]
    SelectOrderingGroups,
    #[error("emitter delivered row {row} is outside batch with {row_count} rows")]
    DeliveryRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter delivered row {row} is outside ack set with {row_count} rows")]
    AcknowledgementRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter rejected row {row} is outside batch with {row_count} rows")]
    RejectionRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter prepared row {row} is outside batch with {row_count} rows")]
    PreparedRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter row {row} is already carried by a prepared payload or resolved")]
    RowAlreadyPrepared { row: usize },
    #[error("emitter connector answered for record {record} of a write with {records} records")]
    UnknownEmitterRecord { record: usize, records: usize },
    #[error("emitter connector answered twice for record {record}")]
    EmitterRecordAnsweredTwice { record: usize },
    /// The connector said a transfer broke after it wrote `records` records, which only an emitter
    /// whose entity, mode and client transport can break a transfer partway may say, and that
    /// emitter declares `ON LOST IN FLIGHT`.
    #[error(
        "emitter connector reported {records} records written on a broken transfer, but the \
         emitter declares no ON LOST IN FLIGHT"
    )]
    UndeclaredLostInFlight { records: usize },
    #[error("emitter connector left {unanswered} of {records} records unanswered")]
    UnansweredEmitterRecords { unanswered: usize, records: usize },
    #[error("emitter connector broke its preparation of batch {batch_index}: {violation}")]
    RowPreparation {
        batch_index: usize,
        violation: RowPreparationViolation,
    },
    #[error("emitter connector broke its division of record {record}: {violation}")]
    RowRequestDivision {
        record: usize,
        violation: RowRequestDivisionViolation,
    },
    #[error("fault injector failed emitter publish")]
    FaultInjected,
    #[error("emitter shutdown while stalled")]
    ShutdownWhileStalled,
    #[error("the emitter gave up committing the rows its connector staged")]
    CommitGivenUp,
    #[error("the emitter could not resolve its flush cadence against the domain clock")]
    FlushTiming,
    #[error("the emitter retry deadline is outside the monotonic clock range")]
    RetryTiming,
    #[error("emitter stop deadline elapsed")]
    StopDeadlineElapsed,
    #[error("emitter final flush failed")]
    FinalFlush,
    #[error("the emitter could not finish its emitter's transport client")]
    FinishTransport,
    #[error("failed to encode emitter batch")]
    EncodeBatch,
    #[error("the node's bounded execution did not take the emitter's encoding")]
    EncodingRefused,
    #[error("failed to publish emitter batch")]
    PublishBatch,
    #[error("emitter publish is stalled")]
    PublishStalled,
    #[error("failed to build the publish batch")]
    BuildPublishBatch,
    /// `publish_failure` is the emitter's description of the publish failure, which its error arms
    /// would otherwise have received for each message of the batch.
    #[error("failed to split a batch whose publish failed ({publish_failure}) into its messages")]
    SplitFailedBatch { publish_failure: String },
    #[error("the source filter of input relay '{relay}' failed")]
    SourceFilter { relay: RelayName },
}

impl EmitterRuntimeError {
    pub(super) fn retry_cause(&self) -> EmitterRetryCause {
        match self {
            Self::ConnectorNotInitialized
            | Self::InitializeConnector
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting => EmitterRetryCause::Connect,
            _ => EmitterRetryCause::Publish,
        }
    }
    pub(super) fn is_retryable_publish_failure(&self) -> bool {
        match self {
            Self::ConnectorNotInitialized
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting
            | Self::PublishBatch
            | Self::PublishStalled
            | Self::EncodingRefused
            | Self::DestinationMisconfigured
            | Self::UnansweredEmitterRecords { .. } => true,
            Self::FlushPolicyNotInitialized
            | Self::HeaderCountMismatch { .. }
            | Self::OrderingGroupCountMismatch { .. }
            | Self::OrderingGroupRowOutOfBounds { .. }
            | Self::SourceRowCountMismatch { .. }
            | Self::MissingSourceRow { .. }
            | Self::SelectOrderingGroups
            | Self::DeliveryRowOutOfBounds { .. }
            | Self::AcknowledgementRowOutOfBounds { .. }
            | Self::RejectionRowOutOfBounds { .. }
            | Self::PreparedRowOutOfBounds { .. }
            | Self::RowAlreadyPrepared { .. }
            | Self::UnknownEmitterRecord { .. }
            | Self::EmitterRecordAnsweredTwice { .. }
            | Self::UndeclaredLostInFlight { .. }
            | Self::RowPreparation { .. }
            | Self::RowRequestDivision { .. }
            | Self::InvalidConnectorConfig
            | Self::InitializeConnector
            | Self::CloseConnector
            | Self::FaultInjected
            | Self::ShutdownWhileStalled
            | Self::CommitGivenUp
            | Self::StopDeadlineElapsed
            | Self::FinalFlush
            | Self::FinishTransport
            | Self::FlushTiming
            | Self::RetryTiming
            | Self::EncodeBatch
            | Self::BuildPublishBatch
            | Self::SplitFailedBatch { .. }
            | Self::SourceFilter { .. } => false,
        }
    }

    /// Whether a retry of this failure waits for the destination, so that the emitter's
    /// `GIVE UP AFTER` counts the wait. An encoding the node's bounded execution could not take yet
    /// judged nothing about the destination: the node holds the work back and the wait is its own.
    pub(super) fn fails_the_destination(&self) -> bool {
        !matches!(self, Self::EncodingRefused)
    }

    /// Whether a retry of this failure waits for the operator to repair the destination's setup,
    /// which status and inspection show as a misconfiguration rather than a transient error.
    pub(super) fn is_misconfiguration(&self) -> bool {
        matches!(
            self,
            Self::DestinationMisconfigured | Self::ResumeMisconfigured
        )
    }

    /// The class the rows of a batch this failure ended carry: the destination or its connector
    /// failing the batch for good is a refusal, a stop or shutdown deadline is Nervix cutting the
    /// work, a batch the codec could not encode is a codec failure, a source filter that could not
    /// run is an evaluation failure, and every broken invariant of the emitter's own bookkeeping
    /// is Nervix breaking its contract.
    pub(super) fn batch_failure_class(&self) -> MessageErrorClass {
        match self {
            Self::ConnectorNotInitialized
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting
            | Self::PublishBatch
            | Self::PublishStalled
            | Self::InvalidConnectorConfig
            | Self::DestinationMisconfigured
            | Self::InitializeConnector
            | Self::CloseConnector
            | Self::FaultInjected
            | Self::FinalFlush
            | Self::FinishTransport => MessageErrorClass::REFUSED,
            Self::ShutdownWhileStalled | Self::StopDeadlineElapsed => {
                MessageErrorClass::INTERRUPTED
            }
            Self::CommitGivenUp => MessageErrorClass::UNAVAILABLE,
            Self::EncodeBatch => MessageErrorClass::CODEC,
            Self::SourceFilter { .. } => MessageErrorClass::EVALUATION,
            Self::EncodingRefused
            | Self::UnansweredEmitterRecords { .. }
            | Self::FlushPolicyNotInitialized
            | Self::HeaderCountMismatch { .. }
            | Self::OrderingGroupCountMismatch { .. }
            | Self::OrderingGroupRowOutOfBounds { .. }
            | Self::SourceRowCountMismatch { .. }
            | Self::MissingSourceRow { .. }
            | Self::SelectOrderingGroups
            | Self::DeliveryRowOutOfBounds { .. }
            | Self::AcknowledgementRowOutOfBounds { .. }
            | Self::RejectionRowOutOfBounds { .. }
            | Self::PreparedRowOutOfBounds { .. }
            | Self::RowAlreadyPrepared { .. }
            | Self::UnknownEmitterRecord { .. }
            | Self::EmitterRecordAnsweredTwice { .. }
            | Self::UndeclaredLostInFlight { .. }
            | Self::RowPreparation { .. }
            | Self::RowRequestDivision { .. }
            | Self::FlushTiming
            | Self::RetryTiming
            | Self::BuildPublishBatch
            | Self::SplitFailedBatch { .. } => MessageErrorClass::INTERNAL,
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the connector failure is formatted through its external Display contract"
    )
)]
pub(super) fn emitter_report(
    context: EmitterRuntimeError,
    error: impl std::fmt::Display,
) -> Report<EmitterRuntimeError> {
    Report::new(context).attach_printable(error.to_string())
}

impl EmitterConnectorContext {
    pub(super) fn record_confirmation_timeout(&self, error: &Report<EmitterRuntimeError>) {
        let timed_out = error.frames().any(|frame| {
            matches!(
                frame.downcast_ref::<nervix_connector::ConfirmationWindowError>(),
                Some(nervix_connector::ConfirmationWindowError::AnswerTimedOut { .. })
            )
        });
        if timed_out {
            self.interactions.record_confirmation_timeout();
        }
    }
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the connector failure becomes a retained status string \
                                   through its external Into contract")
    )]
    pub(super) fn record_failure(&self, error: impl Into<String>) {
        self.status.record_error(error.into());
    }

    /// Publishes the retry the emitter waits `backoff` for after `error`, with the outside
    /// system's back-off hint the wait honours.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the connector retry reason becomes a retained status string through its \
                      external Into contract"
        )
    )]
    pub(super) fn record_retry(
        &self,
        error: impl Into<String>,
        backoff: Duration,
        kind: EmitterRetryKind,
        give_up_at: Option<PhysicalDeadline>,
        hint: Option<nervix_connector::BackoffHint>,
    ) {
        self.status.fail_hinted(
            error.into(),
            Some(EmitterRetryStatus {
                kind,
                reconnect: RuntimeReconnectStatus {
                    backoff,
                    retry_at: Instant::now() + backoff,
                },
                give_up_at,
            }),
            hint,
        );
    }

    /// The handle through which this emitter's connector reaches its node.
    pub(super) fn emitter_host(&self) -> EmitterHost {
        EmitterHost::new(self.clone())
    }

    /// The handle of a pooled emitter, which also carries the lease this host took for it on its
    /// client's pooled client.
    pub(super) fn emitter_host_leasing<K: PooledClient>(
        &self,
        lease: PooledClientLease<K>,
    ) -> EmitterHost {
        EmitterHost::leasing(self.clone(), lease)
    }

    pub(super) fn report_init_error(&self, connector: &str, error: &str) {
        self.runtime.events().report_error(format!(
            "failed to initialize {connector} emitter '{}' in domain '{}': {error}",
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
        warn!(
            domain = self.domain.as_str(),
            emitter = self.emitter.as_str(),
            error,
            "failed to initialize emitter connector"
        );
    }

    pub(super) fn report_close_error(
        &self,
        kind: nervix_models::EmitterEntityKind,
        error: &Report<EmitterRuntimeError>,
    ) {
        let reason = emitter_error_message(error);
        self.runtime.events().report_error(format!(
            "failed to close {} emitter '{}' in domain '{}': {reason}",
            kind.connector(),
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
        warn!(domain = self.domain.as_str(), emitter = self.emitter.as_str(), error = %reason,
            "failed to close emitter connector");
        self.record_failure(reason);
    }

    fn report_publish_error(&self, connector: &str, error: &str) {
        self.runtime.events().report_error(format!(
            "failed to publish {connector} message for emitter '{}' in domain '{}': {error}",
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
        warn!(
            domain = self.domain.as_str(),
            emitter = self.emitter.as_str(),
            error,
            "failed to publish emitter message"
        );
    }

    pub(super) fn report_flush_error(&self, connector: &str, error: &str) {
        self.runtime.events().report_error(format!(
            "failed to flush {connector} rows for emitter '{}' in domain '{}': {error}",
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
        warn!(
            domain = self.domain.as_str(),
            emitter = self.emitter.as_str(),
            error,
            "failed to flush emitter rows"
        );
    }

    /// Records what finishing the emitter's transport client did when the emitter stopped.
    fn record_finished(&self, connector: &str, ending: EmitterEnding, finished: EmitterFinish) {
        match finished {
            EmitterFinish::NothingHeld => debug!(
                domain = self.domain.as_str(),
                emitter = self.emitter.as_str(),
                connector,
                ending = ending.as_ref(),
                "emitter's transport client held no records when it stopped"
            ),
            EmitterFinish::Flushed => info!(
                domain = self.domain.as_str(),
                emitter = self.emitter.as_str(),
                connector,
                ending = ending.as_ref(),
                "emitter sent the records its transport client held"
            ),
        }
    }

    /// Records a finish that did not send every record the emitter's transport client held, which
    /// are lost with the client: as the emitter's transient error, an error event and a warning.
    fn record_unfinished(
        &self,
        connector: &str,
        ending: EmitterEnding,
        error: &Report<EmitterFinishError>,
    ) {
        let reason = format!("{error:#}");
        self.record_failure(reason.clone());
        self.runtime.events().report_error(format!(
            "emitter '{}' in domain '{}' stopped before its {connector} transport client sent \
             every record it held: {reason}",
            self.emitter.as_str(),
            self.domain.as_str(),
        ));
        warn!(
            domain = self.domain.as_str(),
            emitter = self.emitter.as_str(),
            connector,
            ending = ending.as_ref(),
            error = reason,
            "emitter stopped before its transport client sent every record it held"
        );
    }

    /// Reads the emitter's domain execution time for a cadence decision.
    pub(super) fn execution_snapshot(&self) -> EmitterRuntimeResult<DomainExecutionSnapshot> {
        self.clock
            .snapshot()
            .change_context(EmitterRuntimeError::FlushTiming)
    }

    pub(super) fn parse_flush_policy(&self, policy: &FlushPolicy) -> Option<RuntimeFlushPolicy> {
        match Runtime::parse_runtime_node_flush_policy(
            policy,
            self.runtime.data_plane_settings().immediate_flush_minimum(),
        ) {
            Ok(policy) => Some(policy),
            Err(error) => {
                self.runtime.events().report_error(format!(
                    "emitter '{}' in domain '{}' has an invalid flush policy: {error:#}",
                    self.emitter.as_str(),
                    self.domain.as_str()
                ));
                warn!(
                    domain = self.domain.as_str(),
                    emitter = self.emitter.as_str(),
                    error = format!("{error:#}"),
                    "failed to parse emitter flush policy"
                );
                None
            }
        }
    }
}

/// How an emitter describes `error`. Entity failures name the exact entity. Other failures
/// use the connector's description, the TLS file the node cannot use with the reason, the
/// unavailable host service or client, or the outer context.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the failure is formatted through its context's Display contract")
)]
pub(super) fn emitter_error_message<C: error_stack::Context>(error: &Report<C>) -> String {
    if let Some(verification) = EntityVerificationError::description(error) {
        return verification;
    }
    if let Some(missing) = error.downcast_ref::<MissingExternalEntity>() {
        return missing.to_string();
    }
    if let Some(attached) = emitter_attached_message(error) {
        return attached;
    }
    if let Some(unusable) = ClientConfigError::unusable_tls_file(error) {
        return unusable;
    }
    for frame in error.frames() {
        if let Some(refused) = frame.downcast_ref::<HostServiceError>() {
            return refused.to_string();
        }
        if let Some(unopened) = frame.downcast_ref::<SharedClientError>() {
            return unopened.to_string();
        }
        if let Some(unopened) = frame.downcast_ref::<nervix_connector::EmitterOpenError>()
            && unopened.outcome() == nervix_models::ConnectorOutcome::Misconfiguration
        {
            return unopened.to_string();
        }
    }
    error.current_context().to_string()
}

/// The first printable attachment of `error`, which is how an emitter describes its own failure.
pub(super) fn emitter_attached_message<C: error_stack::Context>(
    error: &Report<C>,
) -> Option<String> {
    error.frames().find_map(|frame| match frame.kind() {
        FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
            Some(attachment.to_string())
        }
        FrameKind::Context(_) | FrameKind::Attachment(_) => None,
    })
}

pub(super) fn emitter_publish_error_is_retryable(error: &Report<EmitterRuntimeError>) -> bool {
    error.current_context().is_retryable_publish_failure()
}

/// How a failure of a whole publish batch reads in the message error of each of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EmitterBatchFailure {
    class: MessageErrorClass,
    operation: MessageErrorOperation,
}

impl EmitterBatchFailure {
    /// A batch the emitter's destination failed for good.
    const REFUSED: Self = Self {
        class: MessageErrorClass::REFUSED,
        operation: MessageErrorOperation::Publish,
    };

    /// A batch the emitter stopped retrying once its `GIVE UP AFTER` passed.
    const GIVEN_UP: Self = Self {
        class: MessageErrorClass::UNAVAILABLE,
        operation: MessageErrorOperation::Publish,
    };

    fn of(error: &Report<EmitterRuntimeError>, codec_route: bool) -> Self {
        let context = error.current_context();
        let operation = match (context, codec_route) {
            (EmitterRuntimeError::EncodeBatch, true) => MessageErrorOperation::Encode,
            (EmitterRuntimeError::EncodeBatch, false) => MessageErrorOperation::Values,
            _ => MessageErrorOperation::Publish,
        };
        Self {
            class: context.batch_failure_class(),
            operation,
        }
    }
}

/// The mutable state changed by an emitter loop's publish attempts.
///
/// Keeping these values together makes every event apply the same success, retry and terminal
/// failure transitions. The loop still decides when an attempt starts and whether it is a cadence,
/// force flush or newly received batch.
struct EmitterTaskState {
    connector: EmitterConnectorState,
    buffer: EmitterBatchBuffer,
    retry: EmitterRetrySchedule,
    keepalive: EmitterBufferedKeepalive,
    backoff: RuntimeReconnectBackoff,
    reconnect_on_wake: bool,
    give_up: EmitterGiveUp,
    /// Whether the teardown's deadline ended the emitter's last attempt on the wire.
    attempt_cut: bool,
}

#[derive(Clone, Copy)]
enum EmitterPublishErrorReport {
    Flush,
    Publish,
}

/// How an emitter task's loop ended, which decides who finishes its emitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
enum EmitterEnding {
    /// A stop drained the emitter and finished its emitter before the loop returned.
    Stop,
    /// The loop's relay interaction stopped without a stop, so the loop drained its buffer and
    /// returned with the emitter unfinished.
    InteractionStopped,
    /// Terminal teardown ended the loop wherever it was, possibly in the middle of a publish.
    Teardown,
    /// A receive-limit violation ended the transport while the entity was running.
    ClientStopped,
    /// The drop that destroys the emitter ended the loop at the wait it was in, possibly in the
    /// middle of a publish: everything the emitter holds is released as done and nothing is
    /// finished.
    Discard,
}

#[derive(Clone, Copy)]
struct EmitterPublishOutcomeContext<'a> {
    emitter_label: &'a str,
    codec_route: bool,
    error_report: EmitterPublishErrorReport,
}

impl EmitterPublishOutcomeContext<'_> {
    fn report_error(self, context: &EmitterConnectorContext, reason: &str) {
        match self.error_report {
            EmitterPublishErrorReport::Flush => {
                context.report_flush_error(self.emitter_label, reason)
            }
            EmitterPublishErrorReport::Publish => {
                context.report_publish_error(self.emitter_label, reason)
            }
        }
    }
}

impl EmitterTaskState {
    fn new(
        connector: EmitterConnectorState,
        buffer: EmitterBatchBuffer,
        mut backoff: RuntimeReconnectBackoff,
        give_up: EmitterGiveUp,
        context: &EmitterConnectorContext,
    ) -> Self {
        let reconnect_on_wake = connector.unavailable_reason().is_some();
        let mut retry = EmitterRetrySchedule::new(context.remote_ack_timing.clone());
        if let Some(reason) = connector.unavailable_reason() {
            retry.defer(
                context,
                EmitterRetryDeferral {
                    cause: EmitterRetryCause::Connect,
                    wait: connector.installation_retry_delay(&mut backoff),
                    acks: EmitterAcknowledgements::default(),
                    waiting_for_stall_clear: false,
                    reason: Some(reason),
                    kind: connector.installation_retry_kind(),
                    give_up_at: None,
                    hint: None,
                },
            );
        } else {
            context.status.clear();
        }
        Self {
            connector,
            buffer,
            retry,
            keepalive: EmitterBufferedKeepalive::new(context.remote_ack_timing.clone()),
            backoff,
            reconnect_on_wake,
            give_up,
            attempt_cut: false,
        }
    }

    fn wake(&self, context: &EmitterConnectorContext) -> RuntimeWake {
        let wake = self
            .retry
            .wake(self.connector.cadence_wake(&context.clock, &self.buffer));
        match self.next_give_up() {
            Some(deadline) => wake.with_physical(deadline),
            None => wake,
        }
    }

    /// When the emitter next gives work up: the earliest of its buffered batches' give-up clocks
    /// and the clock of what its connector staged.
    fn next_give_up(&self) -> Option<PhysicalDeadline> {
        let buffered = self.give_up.next_deadline(&self.buffer);
        let staged = self.connector.staged_give_up().deadline();
        match (buffered, staged) {
            (Some(buffered), Some(staged)) => Some(buffered.min(staged)),
            (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
            (None, None) => None,
        }
    }

    /// Whether the emitter holds no work at all: nothing buffered and nothing staged.
    fn holds_nothing(&self) -> bool {
        self.buffer.is_empty() && self.connector.staged_messages() == 0
    }

    /// Gives up every buffered batch and the staged rows whose `GIVE UP AFTER` has passed, and
    /// delivers the failures of everything given up, including what a publish call gave up.
    /// Answers whether anything was given up, or `None` when a drop interrupts staged cleanup.
    async fn give_up_due_work(
        &mut self,
        context: &EmitterConnectorContext,
        batch_context: &mut EmitterBatchContext<'_>,
    ) -> Option<bool> {
        self.give_up.collect(&mut self.buffer).await;
        self.connector
            .give_up_staged_until_drop(
                &mut self.give_up,
                &mut self.buffer,
                &batch_context.node_drop,
            )
            .await?;
        Some(self.deliver_given_up(context, batch_context).await)
    }

    /// Delivers the failures of everything the emitter gave up since it last delivered, and
    /// answers whether there was any.
    ///
    /// When the emitter then holds nothing while its connector is open, no retry is left to run:
    /// the next input is published at once. The status keeps saying why the work was given up,
    /// without a wait, until an attempt succeeds or fails again.
    ///
    /// Once the domain's teardown keeps the emitter's failures from its error arms, their rows count
    /// as undelivered instead.
    async fn deliver_given_up(
        &mut self,
        context: &EmitterConnectorContext,
        batch_context: &mut EmitterBatchContext<'_>,
    ) -> bool {
        let Some(given_up) = self.give_up.take_given_up() else {
            return false;
        };
        let message = given_up.message.clone();
        batch_context.fail_given_up(given_up).await;
        if self.holds_nothing() && self.connector.unavailable_reason().is_none() {
            self.retry.clear();
            context.status.fail(message, None);
        }
        true
    }

    fn keep_buffered_work_alive(&mut self) {
        if !self.retry.is_active() && self.keepalive.take_due() {
            self.connector.pending_acks(&self.buffer).keep_alive();
        }
    }

    /// Whether the emitter takes input while its domain runs: a retry that holds messages takes no
    /// more, which holds the emitter's relays back.
    fn receives_input(&self, held_messages: usize) -> bool {
        !self.retry.is_active() || held_messages == 0
    }

    /// Finishes the emitter after the loop ended without a stop, by the deadline on the task's stop
    /// signal, and records what that did.
    ///
    /// A stopping domain execution gives every emitter that deadline before its teardown ends the
    /// task. A task ended without one, such as a task whose execution was dropped without
    /// stopping, has nothing to bound a finish by, so its emitter closes unfinished.
    async fn finish_after_loop(
        &mut self,
        context: &EmitterConnectorContext,
        connector: &str,
        ending: EmitterEnding,
        deadline: Option<Instant>,
    ) {
        let Some(deadline) = deadline else {
            self.connector.record_unfinished_ending();
            debug!(
                domain = context.domain.as_str(),
                emitter = context.emitter.as_str(),
                connector,
                ending = ending.as_ref(),
                "emitter task ended without a stop deadline, so its emitter is not finished"
            );
            return;
        };
        match self.connector.finish_transport(context, deadline).await {
            Ok(finished) => context.record_finished(connector, ending, finished),
            Err(error) => context.record_unfinished(connector, ending, &error),
        }
    }

    async fn handle_publish_result(
        &mut self,
        result: EmitterPublishResult,
        pending_batch: &mut Option<EmitterPublishBatch>,
        context: &EmitterConnectorContext,
        batch_context: &mut EmitterBatchContext<'_>,
        outcome_context: EmitterPublishOutcomeContext<'_>,
    ) {
        match result {
            Ok(report) => {
                self.backoff.reset();
                self.retry.clear();
                context.status.clear();
                if let Some(report) = report.as_ref() {
                    batch_context.observe_sent(report);
                }
                pending_batch.take();
            }
            // The domain's teardown ends the emitter with what it holds now. A retry, a give-up or
            // an error arm would only be cut in turn, so the records stay where they are, and the
            // emitter counts them as undelivered.
            Err(failure)
                if context.cut_report.is_asked() && !failure.leaves_batch_with_caller() =>
            {
                let (error, _) = failure.into_parts();
                pending_batch.take();
                self.attempt_cut =
                    error.current_context() == &EmitterRuntimeError::StopDeadlineElapsed;
                let reason = emitter_error_message(&error);
                context.record_failure(reason.clone());
                outcome_context.report_error(context, &reason);
                return;
            }
            Err(failure) if emitter_publish_error_is_retryable(failure.error()) => {
                let cause = failure.retry_cause();
                let (error, batch_owner) = failure.into_parts();
                let EmitterRetryWait { wait, hint } = emitter_retry_wait(&mut self.backoff, &error);
                if let EmitterPublishBatchOwner::Caller = batch_owner {
                    let batch = pending_batch.take().verified(
                        "a caller-owned publish failure retains the batch passed to the attempt",
                    );
                    if let Err(retain_error) = self.buffer.push(context, batch.clone()) {
                        self.retry.clear();
                        let reason = emitter_error_message(&retain_error);
                        let failure =
                            EmitterBatchFailure::of(&retain_error, outcome_context.codec_route);
                        batch_context
                            .handle_publish_error_batch(batch, reason, failure)
                            .await;
                        self.deliver_given_up(context, batch_context).await;
                        return;
                    }
                } else {
                    pending_batch.take();
                }
                // The attempt held every buffered batch, so their clocks start with it. What has
                // already been retried for as long as `GIVE UP AFTER` allows is not retried again:
                // with `GIVE UP AFTER 0s` that is everything the attempt held.
                self.give_up.record_failure(&mut self.buffer, &error);
                self.give_up.collect(&mut self.buffer).await;
                if self
                    .connector
                    .give_up_staged_until_drop(
                        &mut self.give_up,
                        &mut self.buffer,
                        &batch_context.node_drop,
                    )
                    .await
                    .is_none()
                {
                    return;
                }
                let reason = emitter_error_message(&error);
                self.reconnect_on_wake = self.connector.reconnect_after(&error, context);
                outcome_context.report_error(context, &reason);
                if !self.holds_nothing() || self.connector.unavailable_reason().is_some() {
                    let kind = match cause {
                        EmitterRetryCause::Commit => EmitterRetryKind::commit(&error),
                        EmitterRetryCause::Publish | EmitterRetryCause::Connect => {
                            EmitterRetryKind::publish(&error)
                        }
                    };
                    self.retry.defer(
                        context,
                        EmitterRetryDeferral {
                            cause,
                            wait,
                            acks: self.connector.pending_acks(&self.buffer),
                            waiting_for_stall_clear: error.current_context()
                                == &EmitterRuntimeError::PublishStalled,
                            reason: Some(&reason),
                            kind,
                            give_up_at: self.next_give_up(),
                            hint,
                        },
                    );
                }
            }
            Err(failure) => {
                self.retry.clear();
                let (error, failed_batches) =
                    failure.drain_failed_batches(pending_batch, &mut self.buffer);
                self.attempt_cut =
                    error.current_context() == &EmitterRuntimeError::StopDeadlineElapsed;
                let reason = emitter_error_message(&error);
                context.record_failure(reason.clone());
                outcome_context.report_error(context, &reason);
                let failure = EmitterBatchFailure::of(&error, outcome_context.codec_route);
                batch_context
                    .handle_publish_error_batches(failed_batches, reason, failure)
                    .await;
            }
        }
        self.deliver_given_up(context, batch_context).await;
    }
}

/// The already prepared dependencies one emitter's event loop drives.
struct EmitterTaskLoop<'a> {
    context: &'a EmitterConnectorContext,
    batch_context: EmitterBatchContext<'a>,
    state: EmitterTaskState,
    interaction: RelayInteraction<EmitterTaskCommand>,
    required_wait: RequiredWaitQueue,
    connector_label: String,
    plan: &'a EmitterStartPlan,
    input_schema: &'a CompiledSchema,
    output_schema: &'a Arc<CompiledSchema>,
    codec: Option<&'a Arc<CompiledCodec>>,
    input_metrics: &'a HashMap<RelayName, NodeInputMetricsHandle>,
    fault_injection: &'a ConfiguredFaultInjection,
    /// The emitter, as a scenario that pauses its accepted input names it.
    accepted_input: &'a DomainNodeRef,
    held_messages: &'a EmitterHeldMessages,
    work_cancel_rx: &'a mut watch::Receiver<bool>,
    shutdown_rx: &'a mut watch::Receiver<bool>,
    stop_rx: &'a mut watch::Receiver<Option<Instant>>,
    stop_signal: &'a watch::Sender<Option<Instant>>,
}

/// Takes the latest flush policy at a buffer boundary. A closed channel can still have an
/// unseen policy from the instance's last reconfiguration.
pub(super) fn pending_emitter_flush_policy(
    updates: &mut watch::Receiver<FlushPolicy>,
) -> Option<FlushPolicy> {
    if matches!(updates.has_changed(), Ok(false)) {
        return None;
    }
    let policy = updates.borrow_and_update();
    policy.has_changed().then(|| policy.clone())
}

/// Wakes an idle emitter after a flush policy change. Losing the policy sender leaves shutdown
/// and command-channel closure to the relay interaction.
async fn wait_for_emitter_flush_policy(updates: &mut watch::Receiver<FlushPolicy>) -> FlushPolicy {
    if updates.changed().await.is_err() {
        return std::future::pending().await;
    }
    updates.borrow_and_update().clone()
}

impl EmitterTask {
    pub(in crate::runtime) fn spawn(
        runtime: &Runtime,
        build: EmitterTaskBuildDeps<'_>,
        emitter: EmitterExecutionPlan,
        plan: EmitterStartPlan,
        unit: Unit,
        inputs: Vec<super::emitter_supervision::EmitterInput>,
    ) -> error_stack::Result<ScheduledEmitterTask, EmitterStartError> {
        let EmitterTaskBuildDeps {
            domain,
            shutdown_tx,
            codecs,
            deps,
        } = build;
        let EmitterTaskDeps {
            input_schema,
            input_parametrization,
            materialized_relay_specs: materialized_stream_specs,
            lookups,
        } = deps;
        let codec = match emitter.codec.as_ref() {
            Some(codec_name) => {
                let Some(codec) = codecs.get(codec_name).cloned() else {
                    return Err(Report::new(EmitterStartError::MissingCodec {
                        codec: codec_name.clone(),
                    }));
                };
                Some(codec)
            }
            None => None,
        };
        if plan.connector.batch().is_some()
            && let Some(codec) = &codec
        {
            codec.check_batch_container().change_context_lazy(|| {
                EmitterStartError::BatchCodec {
                    codec: CodecName::from(&codec.name),
                }
            })?;
        }
        let output_compiled_schema = emitter.output_schema.clone();
        let udfs = runtime.udf_executor(domain);
        let compile_context = RuntimeVmCompileContext {
            settings: runtime.inner.vm_settings,
            available_materialized_streams: &materialized_stream_specs,
            available_lookups: &lookups,
            current_parametrization: &input_parametrization,
            udfs: udfs.as_ref(),
        };
        let programs = EmitterTaskPrograms::compile(
            &emitter,
            &input_schema,
            &output_compiled_schema,
            compile_context,
        )?;
        let task_domain = domain.clone();
        let task_emitter = emitter.name.clone();
        let task_metric_relay = if emitter.inputs.len() == 1 {
            emitter.inputs.first().map(|input| input.relay.clone())
        } else {
            None
        };
        let dispatcher = runtime.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let task_interactions = runtime.inner.metrics.register_emitter_interactions(
            domain,
            &task_emitter,
            unit,
            physical_node_id,
            plan.connector.kind(),
        );
        let task_node = ModelName::from(&emitter.name);
        let mut task_input_metrics = HashMap::new();
        for input in &inputs {
            if task_input_metrics.contains_key(&input.relay) {
                continue;
            }
            let metrics =
                runtime
                    .inner
                    .metrics
                    .resolve_unit_node_input_metrics(NodeBatchMetricsSpec {
                        unit,
                        domain,
                        kind: ModelKind::Emitter,
                        node: &task_node,
                        relay: &input.relay,
                        physical_node_id,
                        direction: "received",
                        branch: None,
                    });
            task_input_metrics.insert(input.relay.clone(), metrics);
        }
        let task_output_metrics = match &task_metric_relay {
            Some(relay) => {
                EmitterOutputMetrics::Relay(runtime.inner.metrics.resolve_node_batch_metrics(
                    NodeBatchMetricsSpec {
                        unit,
                        domain,
                        kind: ModelKind::Emitter,
                        node: &ModelName::from(&emitter.name),
                        relay,
                        physical_node_id,
                        direction: "sent",
                        branch: None,
                    },
                ))
            }
            None => EmitterOutputMetrics::WithoutRelay(
                runtime.inner.metrics.resolve_unit_node_message_metrics(
                    domain,
                    ModelKind::Emitter,
                    &ModelName::from(&emitter.name),
                    unit,
                    physical_node_id,
                    "sent",
                ),
            ),
        };
        let (flush_policy, mut flush_policy_updates) = watch::channel(emitter.flush_policy.clone());
        let error_arms_read_rows = emitter.error_arms_read_rows;
        let without_body = emitter.without_body;
        let task_materialized_state = emitter.materialized_state.clone();
        let fault_injection = runtime.inner.fault_injection.clone();
        let runtime = runtime.clone();
        let mut shutdown_rx = shutdown_tx.subscribe();
        let interaction_shutdown_rx = shutdown_tx.subscribe();
        let mut domain_work_cancel_rx = shutdown_tx.subscribe();
        let mut terminal_shutdown_rx = shutdown_tx.subscribe();
        let routing_shutdown_rx = shutdown_tx.subscribe();
        let (work_cancel, mut work_cancel_rx) = watch::channel(false);
        let task_work_cancel = work_cancel.clone();
        let quiesce_counters = runtime.unit_quiesce_counters(
            domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Emitter, &emitter.name), unit),
        );
        let force_flush = runtime.force_flush_participant(domain, quiesce_counters.clone());
        let held_messages = runtime
            .inner
            .emitter_buffers
            .entry(DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter.name.clone()),
                unit,
            ))
            .or_default()
            .clone();
        let buffered_messages = Arc::new(EmitterBufferedMessages::new(held_messages.clone()));
        let input_collect_policy =
            Runtime::parse_runtime_node_input_collect_policy(emitter.collect_policy.as_ref())
                .change_context(EmitterStartError::CollectPolicy)?;
        let (commands, command_rx) = mpsc::channel(EMITTER_COMMAND_CAPACITY);
        let (stop_signal, mut stop_rx) = watch::channel(None);
        let (discard, task_discard) = super::emitter_supervision::emitter_discard_channel();
        let task_stop_signal = stop_signal.clone();
        let client_stop = nervix_connector::ClientReceiveStop::default();
        let task_client_stop = client_stop.clone();
        let cut_report = Arc::new(cut_report::EmitterCutReport::default());
        let task_cut_report = cut_report.clone();

        let task = nervix_primitives::task::spawn(async move {
            // The installation that started this emitter publishes its domain's routing once the
            // whole domain is in place; a stop, or the domain dropping this emitter, ends the wait.
            let mut routing_stop = stop_rx.clone();
            let mut routing_shutdown = routing_shutdown_rx;
            let stopped = async move {
                nervix_primitives::select! {
                    stop = routing_stop.wait_for(Option::is_some) => {
                        stop.discarded("a signalled stop and a dropped emitter both end the wait");
                    }
                    shutdown = routing_shutdown.wait_for(|stopped| *stopped) => {
                        shutdown.discarded(
                            "a domain shutdown and a dropped domain sender both end the wait",
                        );
                    }
                }
            };
            let Some(shared_routing) = runtime.wait_for_domain_routing(&task_domain, stopped).await
            else {
                return;
            };
            let mut routing = DomainRoutingCache::new(shared_routing.clone());
            // The emitter's explicit FLUSH EACH and COMMIT EACH cadences are domain logical
            // durations, so every emitter binds the domain clock whether or not it collects input.
            let domain_clock = match runtime.bind_domain_clock(&task_domain) {
                Ok(clock) => clock,
                Err(error) => {
                    runtime.events().report_error(format!(
                        "emitter '{}' in domain '{}' could not bind its domain clock: {error:#}",
                        task_emitter.as_str(),
                        task_domain.as_str(),
                    ));
                    return;
                }
            };
            #[cfg(feature = "testing")]
            runtime
                .fault_injection()
                .register_emitter_clock(&task_emitter, &domain_clock);
            // A drop cancels the emitter's work as the domain's teardown does, so a connector
            // still opening gives up at once and the task's loop ends at the drop.
            let discard_requested = task_discard.cancellation();
            let work_cancel_forwarder =
                AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
                    let domain_cancelled = async {
                        *domain_work_cancel_rx.borrow()
                            || domain_work_cancel_rx.changed().await.is_err()
                            || *domain_work_cancel_rx.borrow()
                    };
                    let cancelled = nervix_primitives::select! {
                        cancelled = domain_cancelled => cancelled,
                        () = discard_requested.cancelled() => true,
                    };
                    if cancelled {
                        task_work_cancel.send_replace(true);
                    }
                }));
            let held_buffers = runtime
                .executor()
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Buffers);
            let mut interaction_inputs = Vec::with_capacity(inputs.len());
            for input in inputs {
                let interaction_input = match input_collect_policy {
                    Some(policy) => RelayInteractionInput::collecting(
                        input.relay,
                        input.fan_in,
                        policy,
                        domain_clock.clone(),
                        held_buffers.clone(),
                    ),
                    None => RelayInteractionInput::immediate(input.relay, input.fan_in),
                };
                let interaction_input = match input.relay_unit {
                    Some(relay_unit) => interaction_input.of_relay_unit(relay_unit),
                    None => interaction_input,
                };
                interaction_inputs.push(interaction_input);
            }
            let interaction = RelayInteraction::with_commands(
                interaction_inputs,
                interaction_shutdown_rx,
                Some(force_flush),
                Some(quiesce_counters),
                command_rx,
            )
            .verified(
                "the registry validated this emitter's inputs, and a non-empty input list builds \
                 an interaction",
            );
            let emitter_key = DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    task_domain.clone(),
                    ModelKind::Emitter,
                    task_emitter.clone(),
                ),
                unit,
            );
            let status = runtime.emitter_status(&emitter_key);
            let confirmation_waits = runtime.emitter_confirmation_counter(&emitter_key);
            // The end of this task ends the emitter's instance for its connector: the guard is
            // dropped when the task returns or is aborted, and cancels the token the connector
            // took through its host handle.
            let task_end = CancellationToken::new();
            let _task_end = task_end.clone().drop_guard();
            let context = EmitterConnectorContext {
                task_end,
                client_stop: task_client_stop,
                cut_report: task_cut_report,
                readiness: runtime.register_emitter_readiness(&emitter_key),
                routing: shared_routing,
                metrics_dirty: runtime.unit_branch_metrics_mark(
                    &task_domain,
                    &NodeUnitRef::new(NodeRef::new(ModelKind::Emitter, &task_emitter), unit),
                ),
                status,
                confirmation_waits,
                interactions: task_interactions,
                runtime: runtime.clone(),
                domain: task_domain.clone(),
                emitter: task_emitter.clone(),
                unit,
                udfs,
                clock: domain_clock.clone(),
                remote_ack_timing: runtime.remote_ack_timing().clone(),
                lost_in_flight: plan.lost_in_flight,
            };
            let _registration = super::emitter_supervision::EmitterTaskRegistration::new(&context);
            let failure_status = context.status.clone();
            let _failure_observation = context
                .interactions
                .bind_failure_source(move || failure_status.failures().is_some());
            let backoff = RuntimeReconnectBackoff::from_policy(
                plan.retry_policy,
                runtime.inner.connector_host.retry,
            );
            let buffer = EmitterBatchBuffer::new(
                &context,
                &flush_policy_updates.borrow_and_update(),
                buffered_messages.clone(),
            );
            let connector = EmitterConnectorState::open_until_cancelled(
                &plan,
                &context,
                &input_schema,
                &output_compiled_schema,
                codec.as_ref(),
                &mut work_cancel_rx,
            )
            .await;
            let connector_label = connector.connector_label(&plan.label);
            let state = EmitterTaskState::new(
                connector,
                buffer,
                backoff,
                EmitterGiveUp::new(plan.give_up_after),
                &context,
            );
            let task_emitter_node = ModelName::from(&task_emitter);
            let batch_context = EmitterBatchContext {
                error_routing: &context.routing,
                metrics_dirty: &context.metrics_dirty,
                runtime: &runtime,
                routing: &mut routing,
                domain_clock: &domain_clock,
                domain: &task_domain,
                emitter: &task_emitter,
                node: &task_emitter_node,
                output_metrics: &task_output_metrics,
                interactions: &context.interactions,
                cut_report: &context.cut_report,
                error_arms_read_rows,
                source_filters: &programs.source_filters,
                filter_map: programs.filter_map.as_ref(),
                ordering_group: programs.ordering_group.as_ref(),
                envelope: programs.envelope.as_ref(),
                without_body,
                materialized_state: &task_materialized_state,
                remote_ack_timing: &context.remote_ack_timing,
                node_drop: NodeDrop::new(
                    task_discard.cancellation(),
                    DiscardedWorkKind::UndeliveredRecords,
                ),
                in_hand: 0,
            };
            let mut task_loop = EmitterTaskLoop {
                context: &context,
                batch_context,
                state,
                interaction,
                required_wait: RequiredWaitQueue::default(),
                connector_label,
                plan: &plan,
                input_schema: &input_schema,
                output_schema: &output_compiled_schema,
                codec: codec.as_ref(),
                input_metrics: &task_input_metrics,
                fault_injection: &fault_injection,
                accepted_input: &emitter_key.entity,
                held_messages: &held_messages,
                work_cancel_rx: &mut work_cancel_rx,
                shutdown_rx: &mut shutdown_rx,
                stop_rx: &mut stop_rx,
                stop_signal: &task_stop_signal,
            };
            task_loop
                .run_to_end(
                    &mut terminal_shutdown_rx,
                    task_discard,
                    flush_policy_updates,
                )
                .await;
            drop(work_cancel_forwarder);
        });
        Ok(ScheduledEmitterTask {
            client_stop,
            cut_report,
            commands,
            flush_policy,
            stop_signal,
            task,
            discard,
        })
    }
}

impl EmitterTaskLoop<'_> {
    /// Runs the loop until a stop or a drop ends it or terminal teardown cancels it, and then
    /// finishes the emitter unless the stop already did or the drop destroys it.
    ///
    /// The interaction observes shutdown while waiting for work, but a connector can be inside an
    /// external publish attempt when terminal teardown begins. Dropping the loop at that boundary
    /// releases its volatile prepared requests and unresolved ACK guards without reporting them as
    /// delivered or waiting for the attempt timeout. A teardown that reports what it cuts asks the
    /// emitter first, and the loop is then dropped only once no attempt is on the wire, so the
    /// emitter learns how its last one ended before it answers what it still holds. Every attempt
    /// ends by the deadline the stopping domain execution gave this task. The emitter's transport
    /// client is then finished by the same deadline, so records a publish delivered still reach it.
    ///
    /// A drop does not cancel the loop from here: the rows a step has in hand are known to that step
    /// alone. The loop ends each of its own waits at the drop instead, so the step that waited
    /// releases what it still holds, and everything else the emitter holds is released afterwards.
    async fn run_to_end(
        &mut self,
        terminal_shutdown_rx: &mut watch::Receiver<bool>,
        discard: super::emitter_supervision::EmitterDiscardSignal,
        mut flush_policy_updates: watch::Receiver<FlushPolicy>,
    ) {
        let context = self.context;
        let client_stop = context.client_stop.clone();
        let ending = nervix_primitives::select! {
            biased;
            failure = client_stop.wait() => {
                nervix_connector::EmitterReadiness::mark_unready(context);
                nervix_connector::EmitterEventReporter::report_error(context, failure.to_string());
                EmitterEnding::ClientStopped
            }
            () = context.torn_down(terminal_shutdown_rx) => EmitterEnding::Teardown,
            ending = self.run(&mut flush_policy_updates) => {
                // The drop may have ended a wait of the loop's last step, whatever the step was
                // ending the loop with.
                if self.batch_context.node_drop.is_requested() {
                    EmitterEnding::Discard
                } else {
                    ending
                }
            }
        };
        drop(flush_policy_updates);
        match ending {
            EmitterEnding::Stop => {}
            EmitterEnding::ClientStopped => {
                self.answer_what_it_holds();
                self.state.connector.record_unfinished_ending();
            }
            EmitterEnding::Discard => {
                self.release_held_work_as_done();
                // A drop supplies no deadline to finish by, so the emitter's client closes
                // unfinished.
                self.state.connector.record_unfinished_ending();
                discard.answer(self.batch_context.node_drop.take_released());
            }
            EmitterEnding::InteractionStopped | EmitterEnding::Teardown => {
                self.answer_what_it_holds();
                self.finish_after_loop(ending).await;
            }
        }
        self.state.connector.close_transport(self.context).await;
    }

    /// Prepares one resolved batch for publication while keeping buffered-work acknowledgements
    /// alive if program evaluation waits.
    async fn prepare_resolved_input(
        &mut self,
        source: &RelayName,
        resolved: ResolvedEmitterInput,
    ) -> Option<EmitterPublishBatch> {
        let processing = self.batch_context.prepare_resolved(source, resolved);
        futures_util::pin_mut!(processing);
        loop {
            nervix_primitives::task::consume_budget().await;
            let wake = self
                .state
                .keepalive
                .wake(RuntimeWake::never(), self.state.retry.is_active());
            nervix_primitives::select! {
                result = &mut processing => break result,
                result = wake.wait() => {
                    result.assured("a physical-only keepalive wake has no logical clock failure");
                    self.state.keep_buffered_work_alive();
                }
            }
        }
    }

    /// Resolves one newly arrived batch against `required_wait` and, when ready, prepares and
    /// buffers or publishes it while holding its quiesce work guard.
    async fn handle_arrived_batch(
        &mut self,
        input_relay: RelayName,
        batch: RelayRecordBatch,
        wait_for_required_state: bool,
        work: Option<NodeQuiesceWorkGuard>,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        let dependency_error_acks = batch.acks.clone();
        let handles = MaterializedDomainHandles {
            routing: &mut *self.batch_context.routing,
            domain_clock: self.batch_context.domain_clock,
            domain: self.batch_context.domain,
        };
        let resolution = {
            let resolve = std::pin::pin!(self.required_wait.resolve_arrived(
                self.batch_context.runtime,
                handles,
                input_relay,
                self.batch_context.materialized_state,
                batch,
                wait_for_required_state,
                work,
            ));
            self.batch_context.node_drop.cut(resolve).await
        };
        let Some(resolution) = resolution else {
            self.batch_context
                .node_drop
                .release_shares(&dependency_error_acks);
            return Some(EmitterEnding::Discard);
        };
        match resolution {
            RequiredWaitResolution::Ready {
                input_relay,
                batch,
                values,
                execution_now,
                work,
            } => {
                self.deliver_resolved_batch(
                    input_relay,
                    ResolvedEmitterInput {
                        batch,
                        materialized_values: values,
                        execution_now,
                    },
                    work,
                    flush_policy_updates,
                )
                .await
            }
            RequiredWaitResolution::Failed { error, error_acks } => {
                self.batch_context
                    .runtime
                    .handle_internal_processor_error_for_acks(
                        self.batch_context.domain,
                        ModelKind::Emitter,
                        self.batch_context.emitter,
                        error_acks.iter(),
                        &error,
                    );
                None
            }
            RequiredWaitResolution::Waiting
            | RequiredWaitResolution::Finished
            | RequiredWaitResolution::Empty => None,
        }
    }

    /// Drains ready batches from the front of `required_wait` in strict FIFO order until the queue
    /// is empty, the front batch still lacks required state, or a drop/teardown ends the loop.
    async fn drain_ready_required_wait(
        &mut self,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        while !self.required_wait.is_empty() {
            nervix_primitives::task::consume_budget().await;
            if self.batch_context.node_drop.is_requested() {
                return Some(EmitterEnding::Discard);
            }
            if self.context.cut_report.is_asked() {
                return Some(EmitterEnding::Teardown);
            }
            let handles = MaterializedDomainHandles {
                routing: &mut *self.batch_context.routing,
                domain_clock: self.batch_context.domain_clock,
                domain: self.batch_context.domain,
            };
            let resolution = {
                let resolve = std::pin::pin!(self.required_wait.resolve_front(
                    self.batch_context.runtime,
                    handles,
                    self.batch_context.materialized_state,
                ));
                self.batch_context.node_drop.cut(resolve).await
            };
            let Some(resolution) = resolution else {
                return Some(EmitterEnding::Discard);
            };
            match resolution {
                RequiredWaitResolution::Ready {
                    input_relay,
                    batch,
                    values,
                    execution_now,
                    work,
                } => {
                    if let Some(ending) = self
                        .deliver_resolved_batch(
                            input_relay,
                            ResolvedEmitterInput {
                                batch,
                                materialized_values: values,
                                execution_now,
                            },
                            work,
                            flush_policy_updates,
                        )
                        .await
                    {
                        return Some(ending);
                    }
                }
                RequiredWaitResolution::Failed { error, error_acks } => {
                    self.batch_context
                        .runtime
                        .handle_internal_processor_error_for_acks(
                            self.batch_context.domain,
                            ModelKind::Emitter,
                            self.batch_context.emitter,
                            error_acks.iter(),
                            &error,
                        );
                }
                RequiredWaitResolution::Finished => {}
                RequiredWaitResolution::Waiting | RequiredWaitResolution::Empty => break,
            }
        }
        None
    }

    /// Evaluates and buffers or publishes one resolved input batch, holding `work` as admitted
    /// work until the batch has entered the emitter buffer or finished publishing.
    async fn deliver_resolved_batch(
        &mut self,
        input_relay: RelayName,
        resolved: ResolvedEmitterInput,
        _work: Option<NodeQuiesceWorkGuard>,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> Option<EmitterEnding> {
        let fault_injection = self.fault_injection;
        let accepted_input = self.accepted_input;
        self.batch_context.in_hand = 1;
        let prepared = {
            let processing = std::pin::pin!(self.prepare_resolved_input(&input_relay, resolved));
            fault_injection
                .run_accepted_processor_input(accepted_input, processing)
                .await
        };
        self.batch_context.in_hand = 0;
        let publish_batch = prepared?;
        // Processing can wait for an executor. Use the policy published during that wait before
        // adding the prepared batch to the buffer.
        self.apply_pending_flush_policy(flush_policy_updates);
        self.state.keepalive.include_batch(&publish_batch);

        if self.interaction.is_draining() {
            if let Err(error) = self
                .state
                .buffer
                .retain_without_cadence(publish_batch.clone())
            {
                let reason = emitter_error_message(&error);
                let failure = EmitterBatchFailure::of(&error, self.codec.is_some());
                self.batch_context
                    .handle_publish_error_batch(publish_batch, reason, failure)
                    .await;
            } else if !self.interaction.is_terminal_drain() {
                self.state.retry.include_acks(publish_batch.merged_acks());
            }
            return None;
        }

        if self.state.retry.is_active()
            || emitter_unavailable_reason(
                &self.state.connector,
                self.fault_injection,
                &self.context.emitter,
            )
            .is_some()
        {
            let unavailable = emitter_unavailable_reason(
                &self.state.connector,
                self.fault_injection,
                &self.context.emitter,
            );
            if let Err(error) = self.state.buffer.push(self.context, publish_batch.clone()) {
                let reason = emitter_error_message(&error);
                let failure = EmitterBatchFailure::of(&error, self.codec.is_some());
                self.batch_context
                    .handle_publish_error_batch(publish_batch, reason, failure)
                    .await;
                return None;
            }
            self.state.retry.include_acks(publish_batch.merged_acks());
            // A batch the emitter holds because it cannot reach its destination at all has failed
            // its first attempt. One that only waits for a retry already scheduled has not been
            // attempted yet.
            if let Some(reason) = unavailable.as_deref() {
                self.state.give_up.record_unavailable(
                    &mut self.state.buffer,
                    reason,
                    self.state.connector.unavailable_code(),
                );
            }
            if !self.state.retry.is_active() {
                self.state.retry.defer(
                    self.context,
                    EmitterRetryDeferral {
                        cause: self.state.connector.retry_cause(),
                        wait: self
                            .state
                            .connector
                            .installation_retry_delay(&mut self.state.backoff),
                        acks: self.state.connector.pending_acks(&self.state.buffer),
                        waiting_for_stall_clear: self
                            .fault_injection
                            .emitter_should_stall(&self.context.emitter),
                        reason: unavailable.as_deref(),
                        kind: self.state.connector.installation_retry_kind(),
                        give_up_at: self.state.next_give_up(),
                        hint: None,
                    },
                );
                if let Some(reason) = unavailable.as_deref() {
                    self.context
                        .report_publish_error(&self.connector_label, reason);
                }
            }
            self.state.reconnect_on_wake |= self.state.connector.unavailable_reason().is_some();
            return None;
        }

        let mut pending_batch = Some(publish_batch);
        let publish_result = {
            let EmitterTaskState {
                connector,
                buffer,
                backoff,
                give_up,
                ..
            } = &mut self.state;
            let mut control = EmitterPublishControl {
                fault_injection: self.fault_injection,
                shutdown_rx: &mut *self.shutdown_rx,
                stop_rx: &mut *self.stop_rx,
                backoff,
                give_up,
            };
            // The buffer takes the batch before the publish begins, so a drop that ends it finds
            // the batch there.
            let publish = std::pin::pin!(
                connector.publish_batch(
                    self.context,
                    &mut control,
                    buffer,
                    pending_batch
                        .as_ref()
                        .verified("this branch only runs while a batch is pending")
                        .clone(),
                )
            );
            self.batch_context.node_drop.cut(publish).await
        };
        let Some(publish_result) = publish_result else {
            return Some(EmitterEnding::Discard);
        };
        self.state
            .handle_publish_result(
                publish_result,
                &mut pending_batch,
                self.context,
                &mut self.batch_context,
                EmitterPublishOutcomeContext {
                    emitter_label: &self.connector_label,
                    codec_route: self.codec.is_some(),
                    error_report: EmitterPublishErrorReport::Publish,
                },
            )
            .await;
        None
    }

    /// Releases as done everything the emitter holds once its loop has ended at the drop that
    /// destroys it: the input its relays delivered that it has not taken, the batches parked on
    /// `REQUIRED WAIT`, the rows its buffer holds unresolved, a publish the drop cut off included,
    /// the work it gave up and has not offered to its error arms, and the rows its connector staged
    /// for a commit. The rows the loop's last step had in hand were released by that step, as its
    /// wait ended.
    fn release_held_work_as_done(&mut self) {
        let node_drop = &mut self.batch_context.node_drop;
        node_drop.release_held_input(&mut self.interaction);
        self.required_wait.release_for_drop(node_drop);
        node_drop.count_released(self.state.buffer.release_as_done());
        node_drop.count_released(self.state.give_up.release_as_done());
        node_drop.count_released(self.state.connector.release_staged_as_done());
        self.state.retry.clear();
    }

    /// Finishes the emitter once the loop ended without a stop, by the deadline on the task's stop
    /// signal.
    async fn finish_after_loop(&mut self, ending: EmitterEnding) {
        let deadline = *self.stop_rx.borrow();
        self.state
            .finish_after_loop(self.context, &self.connector_label, ending, deadline)
            .await;
    }

    fn apply_flush_policy(&mut self, policy: &FlushPolicy) {
        if let Err(error) = self.state.buffer.reconfigure(self.context, policy) {
            let reason = emitter_error_message(&error);
            self.context.record_failure(reason.clone());
            self.context
                .report_flush_error(&self.connector_label, &reason);
        }
    }

    fn apply_pending_flush_policy(&mut self, updates: &mut watch::Receiver<FlushPolicy>) {
        if let Some(policy) = pending_emitter_flush_policy(updates) {
            self.apply_flush_policy(&policy);
        }
    }

    /// Reports input the relay interaction could not collect, and fails its acknowledgements.
    fn fail_collected_input(&self, failure: &RelayInteractionFailure) {
        self.context
            .report_flush_error(&self.connector_label, &format!("{:#}", failure.error));
        self.context
            .runtime
            .handle_internal_processor_error_for_acks(
                &self.context.domain,
                ModelKind::Emitter,
                &self.context.emitter,
                [&failure.acks],
                &failure.error,
            );
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the retained emitter task handles input, retries, flush and commit cadence"
        )
    )]
    async fn run(
        &mut self,
        flush_policy_updates: &mut watch::Receiver<FlushPolicy>,
    ) -> EmitterEnding {
        // Replacements of the domain clock's installation wake the emitter while it cannot read
        // the clock.
        let mut clock_changes = self.context.clock.subscribe_changes();
        let mut clock_unreadable = false;
        // A stop of the domain that begins or is called off changes whether a retrying emitter or
        // one holding a `REQUIRED WAIT` batch takes input.
        let mut domain_stopping = self.context.clock.follow_stopping();
        loop {
            nervix_primitives::task::consume_budget().await;
            // A wait of the last step may have ended at the drop. The step released the rows it had
            // in hand, so nothing is left for the loop to do.
            if self.batch_context.node_drop.is_requested() {
                break EmitterEnding::Discard;
            }
            // The domain's teardown asks what the emitter holds at the end. A turn it began now
            // would only be cut.
            if self.context.cut_report.is_asked() {
                break EmitterEnding::Teardown;
            }
            self.apply_pending_flush_policy(flush_policy_updates);
            if self.state.buffer.is_empty() && self.state.connector.staged_messages() == 0 {
                self.state.keepalive.clear();
            }
            let retry_active = self.state.retry.is_active();
            let waiting_for_state = !self.required_wait.is_empty();
            // The drain of a stopping domain waits for everything the relays hold, and for the
            // routes and requests that wait for room behind them. While every node stops the
            // domain, an emitter whose retry or `REQUIRED WAIT` holds records therefore takes its
            // input too: it rests here with them in arrival order, and every other consumer of
            // those relays gets its share. When only this node stops, the others keep what they
            // hold for the emitter's next owner. An emitter that delivers never reads which of
            // them is the case.
            let retry_holds_records = !self.state.receives_input(self.held_messages.held());
            let holds_input = retry_holds_records || waiting_for_state;
            let refuses_input =
                holds_input && *domain_stopping.borrow_and_update() != DomainStopping::EveryNode;
            let next = if clock_unreadable {
                // The cadence's logical deadlines wait for the clock to change; the keepalive beat
                // alone stays, so the acknowledgements the emitter holds stay alive.
                let wake = self
                    .state
                    .keepalive
                    .wake(RuntimeWake::never(), retry_active);
                futures_util::future::Either::Left(self.interaction.next_holding_input(wake))
            } else {
                // Registered before the wake reads the clock, so a replacement after a failed
                // read wakes the wait that follows it.
                clock_changes.mark_unchanged();
                // Retry replaces ordinary flush wakes; the keepalive beat joins that final wake so
                // it still runs while a physical retry owns publication.
                let wake = self
                    .state
                    .keepalive
                    .wake(self.state.wake(self.context), retry_active);
                futures_util::future::Either::Right(
                    self.interaction.next_with_input(wake, !refuses_input),
                )
            };
            let work = nervix_primitives::select! {
                biased;
                () = self.required_wait.until_ready(), if waiting_for_state => {
                    if let Some(ending) = self.drain_ready_required_wait(flush_policy_updates).await {
                        break ending;
                    }
                    continue;
                }
                work = next => work,
                policy = wait_for_emitter_flush_policy(flush_policy_updates) => {
                    self.apply_flush_policy(&policy);
                    clock_unreadable = false;
                    continue;
                }
                changed = clock_changes.changed(), if clock_unreadable => {
                    changed.assured(
                        "the emitter's bound clock holds its lifecycle notification sender",
                    );
                    clock_unreadable = false;
                    continue;
                }
                changed = domain_stopping.changed(), if holds_input => {
                    changed.assured(
                        "the emitter's bound clock holds the sender that announces a stop",
                    );
                    continue;
                }
                // Polled last, so a batch that is ready costs the loop no registration with the
                // drop, which the loop's next turn reads.
                () = self.batch_context.node_drop.requested().cancelled() => {
                    break EmitterEnding::Discard;
                }
            };
            let work = match work {
                Ok(work) => work,
                // The emitter holds work whose cadence it cannot resolve, because the domain
                // clock is not readable in this generation. There is no wall-clock fallback
                // for a logical cadence, so the work stays buffered and unpublished until the
                // clock changes, while the keepalive beat keeps the acknowledgements it owns
                // alive.
                Err(failure) if failure.error.current_context().is_wake_timing() => {
                    self.context.record_failure(format!("{:#}", failure.error));
                    clock_unreadable = true;
                    continue;
                }
                Err(failure) => {
                    self.fail_collected_input(&failure);
                    continue;
                }
            };
            let (input_event, work) = work.into_parts();
            if clock_unreadable && matches!(input_event, RelayInteractionEvent::Wake) {
                // The keepalive beat: the held acknowledgements stay alive, and the cadence keeps
                // waiting for the clock to change.
                self.state.keep_buffered_work_alive();
                continue;
            }
            // Any other event may change what the emitter holds, so its next wake is computed
            // from the clock again.
            clock_unreadable = false;
            match input_event {
                RelayInteractionEvent::Command(EmitterTaskCommand::Stop { deadline, response }) => {
                    if response.is_closed() {
                        clear_emitter_stop_signal(self.stop_signal, deadline);
                        continue;
                    }
                    if !self.required_wait.is_empty()
                        && let Some(ending) =
                            self.drain_ready_required_wait(flush_policy_updates).await
                    {
                        clear_emitter_stop_signal(self.stop_signal, deadline);
                        break ending;
                    }
                    if self.held_messages.held() > 0
                        && let Some(reason) = emitter_unavailable_reason(
                            &self.state.connector,
                            self.fault_injection,
                            &self.context.emitter,
                        )
                    {
                        self.context.record_failure(reason.clone());
                        self.context
                            .report_flush_error(&self.connector_label, &reason);
                        clear_emitter_stop_signal(self.stop_signal, deadline);
                        response
                            .send(Err(Report::new(EmitterRuntimeError::FinalFlush)
                                .attach_printable(format!(
                                    "emitter final flush failed: {reason}"
                                ))))
                            .means_peer_left("emitter stop requester");
                        continue;
                    }
                    let kind = EmitterPublishAttemptKind::from_retry(self.state.retry.is_active());
                    let EmitterTaskState {
                        connector,
                        buffer,
                        backoff,
                        give_up,
                        ..
                    } = &mut self.state;
                    let mut control = EmitterPublishControl {
                        fault_injection: self.fault_injection,
                        shutdown_rx: &mut *self.shutdown_rx,
                        stop_rx: &mut *self.stop_rx,
                        backoff,
                        give_up,
                    };
                    let drained = {
                        let drain = std::pin::pin!(connector.drain_for_stop(
                            &self.connector_label,
                            self.context,
                            &mut control,
                            buffer,
                            deadline,
                            kind,
                        ));
                        self.batch_context.node_drop.cut(drain).await
                    };
                    let Some(drained) = drained else {
                        break EmitterEnding::Discard;
                    };
                    let deadline_elapsed =
                        matches!(drained, EmitterStopDrainOutcome::DeadlineElapsed);
                    self.state
                        .deliver_given_up(self.context, &mut self.batch_context)
                        .await;
                    let result = match drained {
                        EmitterStopDrainOutcome::Finished { report, finished } => {
                            self.state.backoff.reset();
                            self.state.retry.clear();
                            self.context.status.clear();
                            if let Some(report) = report.as_ref() {
                                self.batch_context.observe_sent(report);
                            }
                            self.context.record_finished(
                                &self.connector_label,
                                EmitterEnding::Stop,
                                finished,
                            );
                            Ok(())
                        }
                        EmitterStopDrainOutcome::Failed(error) => {
                            let reason = emitter_error_message(&error);
                            self.context.record_failure(reason.clone());
                            self.context
                                .report_flush_error(&self.connector_label, &reason);
                            Err(Report::new(EmitterRuntimeError::FinalFlush)
                                .attach_printable(format!("emitter final flush failed: {reason}")))
                        }
                        EmitterStopDrainOutcome::DeadlineElapsed => {
                            let reason = format!(
                                "emitter '{}' did not drain before its configured deadline",
                                self.context.emitter.as_str()
                            );
                            self.context
                                .report_flush_error(&self.connector_label, &reason);
                            Err(Report::new(EmitterRuntimeError::StopDeadlineElapsed)
                                .attach_printable(reason))
                        }
                    };
                    let should_stop = result.is_ok();
                    if !should_stop {
                        clear_emitter_stop_signal(self.stop_signal, deadline);
                    }
                    if response.send(result).is_ok() && should_stop {
                        break EmitterEnding::Stop;
                    }
                    if should_stop {
                        clear_emitter_stop_signal(self.stop_signal, deadline);
                    }
                    // The deadline may have cut off staged-file cleanup. The stop has its
                    // answer, and this emitter finishes giving up those rows before it handles
                    // more work that could stage or commit them.
                    if deadline_elapsed {
                        let Some(gave_up) = self
                            .state
                            .connector
                            .give_up_staged_until_drop(
                                &mut self.state.give_up,
                                &mut self.state.buffer,
                                &self.batch_context.node_drop,
                            )
                            .await
                        else {
                            break EmitterEnding::Discard;
                        };
                        if gave_up {
                            self.state
                                .deliver_given_up(self.context, &mut self.batch_context)
                                .await;
                        }
                    }
                }
                RelayInteractionEvent::ForceFlush(completion) => {
                    // Check parked `REQUIRED WAIT` batches before completing the flush so state
                    // that arrived before this confirming generation releases its batches before
                    // the stop can observe the domain at rest.
                    if !self.required_wait.is_empty()
                        && let Some(ending) =
                            self.drain_ready_required_wait(flush_policy_updates).await
                    {
                        completion.complete();
                        break ending;
                    }
                    if self.held_messages.held() > 0
                        && let Some(reason) = emitter_unavailable_reason(
                            &self.state.connector,
                            self.fault_injection,
                            &self.context.emitter,
                        )
                    {
                        self.state
                            .retry
                            .include_acks(self.state.connector.pending_acks(&self.state.buffer));
                        // Not reaching the destination fails every batch the emitter holds.
                        self.state.give_up.record_unavailable(
                            &mut self.state.buffer,
                            &reason,
                            self.state.connector.unavailable_code(),
                        );
                        if self
                            .state
                            .give_up_due_work(self.context, &mut self.batch_context)
                            .await
                            .is_none()
                        {
                            completion.complete();
                            break EmitterEnding::Discard;
                        }
                        let kind = self.state.connector.installation_retry_kind();
                        if self.state.retry.is_active() {
                            let backoff = self.state.backoff.next_delay();
                            self.context.record_retry(
                                reason.clone(),
                                backoff,
                                kind,
                                self.state.next_give_up(),
                                None,
                            );
                        } else {
                            self.state.retry.defer(
                                self.context,
                                EmitterRetryDeferral {
                                    cause: self.state.connector.retry_cause(),
                                    wait: self
                                        .state
                                        .connector
                                        .installation_retry_delay(&mut self.state.backoff),
                                    acks: self.state.connector.pending_acks(&self.state.buffer),
                                    waiting_for_stall_clear: self
                                        .fault_injection
                                        .emitter_should_stall(&self.context.emitter),
                                    reason: Some(&reason),
                                    kind,
                                    give_up_at: self.state.next_give_up(),
                                    hint: None,
                                },
                            );
                        }
                        self.context
                            .report_flush_error(&self.connector_label, &reason);
                        completion.complete();
                        continue;
                    }
                    // A stopping domain's drain waits for no record a retry holds: for its
                    // generations, a scheduled retry owns publication and publishes the buffer
                    // when it is due, so the generation releases nothing and completes at once.
                    let stopping = self.context.clock.is_stopping();
                    if stopping && self.state.retry.is_active() {
                        completion.complete();
                        continue;
                    }
                    let publish_result = {
                        let EmitterTaskState {
                            connector,
                            buffer,
                            backoff,
                            retry,
                            give_up,
                            ..
                        } = &mut self.state;
                        let mut control = EmitterPublishControl {
                            fault_injection: self.fault_injection,
                            shutdown_rx: &mut *self.shutdown_rx,
                            stop_rx: &mut *self.stop_rx,
                            backoff,
                            give_up,
                        };
                        let flush = std::pin::pin!(async {
                            if stopping {
                                // One attempt: a failure goes back to the retry schedule, so the
                                // stop's generation never waits out an unavailable destination.
                                connector
                                    .flush_now(
                                        &self.connector_label,
                                        self.context,
                                        &mut control,
                                        buffer,
                                        EmitterPublishAttemptKind::from_retry(false),
                                    )
                                    .await
                            } else {
                                // Every other drain waits for what the emitter holds: its
                                // generation publishes a record a retry holds at once and retries
                                // inline until the destination takes it, the stop deadline passes
                                // or the task shuts down.
                                connector
                                    .flush_all(
                                        &self.connector_label,
                                        self.context,
                                        &mut control,
                                        buffer,
                                        EmitterPublishAttemptKind::from_retry(retry.is_active()),
                                    )
                                    .await
                            }
                        });
                        self.batch_context.node_drop.cut(flush).await
                    };
                    let Some(publish_result) = publish_result else {
                        break EmitterEnding::Discard;
                    };
                    let publish_result = publish_result.map_err(EmitterPublishFailure::buffer);
                    let mut pending_batch = None;
                    self.state
                        .handle_publish_result(
                            publish_result,
                            &mut pending_batch,
                            self.context,
                            &mut self.batch_context,
                            EmitterPublishOutcomeContext {
                                emitter_label: &self.connector_label,
                                codec_route: self.codec.is_some(),
                                error_report: EmitterPublishErrorReport::Flush,
                            },
                        )
                        .await;
                    completion.complete();
                }
                RelayInteractionEvent::Stopped(reason) => {
                    debug!(
                        domain = self.context.domain.as_str(),
                        emitter = self.context.emitter.as_str(),
                        ?reason,
                        "emitter relay interaction stopped"
                    );
                    if self.context.cut_report.is_asked() {
                        break EmitterEnding::Teardown;
                    }
                    if self.held_messages.held() > 0
                        && let Some(reason) = emitter_unavailable_reason(
                            &self.state.connector,
                            self.fault_injection,
                            &self.context.emitter,
                        )
                    {
                        self.context.record_failure(reason.clone());
                        self.context
                            .report_flush_error(&self.connector_label, &reason);
                        let pending = self.state.buffer.drain_pending();
                        self.batch_context
                            .handle_publish_error_batches(
                                pending,
                                reason,
                                EmitterBatchFailure::REFUSED,
                            )
                            .await;
                        break EmitterEnding::InteractionStopped;
                    }
                    let flush_result = {
                        let kind =
                            EmitterPublishAttemptKind::from_retry(self.state.retry.is_active());
                        let EmitterTaskState {
                            connector,
                            buffer,
                            backoff,
                            give_up,
                            ..
                        } = &mut self.state;
                        let mut control = EmitterPublishControl {
                            fault_injection: self.fault_injection,
                            shutdown_rx: &mut *self.shutdown_rx,
                            stop_rx: &mut *self.stop_rx,
                            backoff,
                            give_up,
                        };
                        let flush = std::pin::pin!(connector.flush_all(
                            &self.connector_label,
                            self.context,
                            &mut control,
                            buffer,
                            kind,
                        ));
                        self.batch_context.node_drop.cut(flush).await
                    };
                    let Some(flush_result) = flush_result else {
                        break EmitterEnding::Discard;
                    };
                    self.state
                        .deliver_given_up(self.context, &mut self.batch_context)
                        .await;
                    match flush_result {
                        Ok(Some(report)) => self.batch_context.observe_sent(&report),
                        Ok(None) => {}
                        Err(error) => {
                            let reason = emitter_error_message(&error);
                            self.context.record_failure(reason.clone());
                            self.context
                                .report_flush_error(&self.connector_label, &reason);
                            let pending = self.state.buffer.drain_pending();
                            let failure = EmitterBatchFailure::of(&error, self.codec.is_some());
                            self.batch_context
                                .handle_publish_error_batches(pending, reason, failure)
                                .await;
                        }
                    }
                    break EmitterEnding::InteractionStopped;
                }
                RelayInteractionEvent::Wake => {
                    self.state.keep_buffered_work_alive();
                    // Liveness alone is not a publication attempt: it must not reset retry
                    // backoff, clear status or advance a logical cadence.
                    // An unreadable logical clock returns through the interaction's existing
                    // timing-error path on the next iteration, retaining all buffered work.
                    if !matches!(self.state.wake(self.context).is_reached(), Ok(true)) {
                        continue;
                    }
                    // Work the emitter has retried for as long as its `GIVE UP AFTER` allows fails
                    // now, before any further attempt carries it.
                    let Some(gave_up) = self
                        .state
                        .give_up_due_work(self.context, &mut self.batch_context)
                        .await
                    else {
                        break EmitterEnding::Discard;
                    };
                    if gave_up && !self.state.retry.is_active() {
                        continue;
                    }
                    let retry_was_active = self.state.retry.is_active();
                    let retry_is_due = self.state.retry.retry_is_due();
                    let stall_cleared = self.state.retry.release_if_stall_cleared(
                        self.fault_injection
                            .emitter_should_stall(&self.context.emitter),
                    );
                    if !retry_is_due && !stall_cleared {
                        continue;
                    }
                    let retry_attempt = retry_was_active && (retry_is_due || stall_cleared);
                    if self.state.reconnect_on_wake
                        || self.state.connector.unavailable_reason().is_some()
                    {
                        let acks = self.state.connector.pending_acks(&self.state.buffer);
                        let context = self.context;
                        let measure_wait = self.state.give_up.measures_client_wait();
                        let reopen = context.remote_ack_timing.keep_alive_while(&acks, async {
                            if self.state.connector.retries_installation() {
                                self.state.connector = EmitterConnectorState::open_until_cancelled(
                                    self.plan,
                                    self.context,
                                    self.input_schema,
                                    self.output_schema,
                                    self.codec,
                                    &mut *self.work_cancel_rx,
                                )
                                .await;
                            } else {
                                self.state
                                    .connector
                                    .resume_until_cancelled(self.context, &mut *self.work_cancel_rx)
                                    .await
                                    .discarded(
                                        "the retained connector records its resume failure for \
                                         the host retry",
                                    );
                            }
                        });
                        // A drop cancels the emitter's work, which ends the reopen wherever it
                        // waits. A reopen the drop ended failed for the drop, not for the
                        // destination, so the loop ends here, before it counts a failed
                        // reconnect and publishes a retry for an emitter that is going away.
                        let ((), waited) = measure_client_capacity_wait(measure_wait, reopen).await;
                        if self.batch_context.node_drop.is_requested() {
                            break EmitterEnding::Discard;
                        }
                        self.state.buffer.exclude_client_wait(waited);
                        self.state
                            .buffer
                            .report_staged_messages(self.state.connector.staged_messages());
                        if let Some(reason) = self.state.connector.unavailable_reason() {
                            let reason = reason.to_owned();
                            // A reconnect that failed is a failed attempt for every batch held.
                            self.state.give_up.record_unavailable(
                                &mut self.state.buffer,
                                &reason,
                                self.state.connector.unavailable_code(),
                            );
                            if self
                                .state
                                .give_up_due_work(self.context, &mut self.batch_context)
                                .await
                                .is_none()
                            {
                                break EmitterEnding::Discard;
                            }
                            self.state.retry.defer(
                                self.context,
                                EmitterRetryDeferral {
                                    cause: EmitterRetryCause::Connect,
                                    wait: self
                                        .state
                                        .connector
                                        .installation_retry_delay(&mut self.state.backoff),
                                    acks: self.state.connector.pending_acks(&self.state.buffer),
                                    waiting_for_stall_clear: false,
                                    reason: Some(&reason),
                                    kind: self.state.connector.installation_retry_kind(),
                                    give_up_at: self.state.next_give_up(),
                                    hint: None,
                                },
                            );
                            self.state.reconnect_on_wake = true;
                            continue;
                        }
                        self.state.reconnect_on_wake = false;
                    }
                    let publish_result = {
                        let EmitterTaskState {
                            connector,
                            buffer,
                            backoff,
                            give_up,
                            ..
                        } = &mut self.state;
                        let mut control = EmitterPublishControl {
                            fault_injection: self.fault_injection,
                            shutdown_rx: &mut *self.shutdown_rx,
                            stop_rx: &mut *self.stop_rx,
                            backoff,
                            give_up,
                        };
                        let flush = std::pin::pin!(connector.flush_due(
                            &self.connector_label,
                            self.context,
                            &mut control,
                            buffer,
                            retry_attempt,
                        ));
                        self.batch_context.node_drop.cut(flush).await
                    };
                    let Some(publish_result) = publish_result else {
                        break EmitterEnding::Discard;
                    };
                    let publish_result = publish_result.map_err(EmitterPublishFailure::buffer);
                    let mut pending_batch = None;
                    self.state
                        .handle_publish_result(
                            publish_result,
                            &mut pending_batch,
                            self.context,
                            &mut self.batch_context,
                            EmitterPublishOutcomeContext {
                                emitter_label: &self.connector_label,
                                codec_route: self.codec.is_some(),
                                error_report: EmitterPublishErrorReport::Flush,
                            },
                        )
                        .await;
                }
                RelayInteractionEvent::Batch {
                    relay: input_relay,
                    batch,
                } => {
                    let input_metrics = self
                        .input_metrics
                        .get(&input_relay)
                        .verified("the task resolves metrics for every declared emitter input");
                    input_metrics.observe_delivery(&batch.delivery_observation(actual_utc_now()));
                    self.context.metrics_dirty.mark();
                    let wait_for_required_state = !self.interaction.is_terminal_drain();
                    if let Some(ending) = self
                        .handle_arrived_batch(
                            input_relay,
                            batch,
                            wait_for_required_state,
                            work,
                            flush_policy_updates,
                        )
                        .await
                    {
                        break ending;
                    }
                }
            }
        }
    }
}

impl EmitterBatchContext<'_> {
    fn observe_sent(&self, report: &PublishReport) {
        self.output_metrics.observe(report);
        self.metrics_dirty.mark();
    }

    async fn handle_publish_error_batches(
        &mut self,
        batches: Vec<EmitterPublishBatch>,
        reason: String,
        failure: EmitterBatchFailure,
    ) {
        self.in_hand = batches.len().arch_into();
        for batch in batches {
            self.fail_unresolved_rows(batch, reason.clone(), failure, None)
                .await;
            self.let_go_of_a_batch();
        }
    }

    async fn handle_publish_error_batch(
        &mut self,
        batch: EmitterPublishBatch,
        reason: String,
        failure: EmitterBatchFailure,
    ) {
        self.handle_publish_error_batches(vec![batch], reason, failure)
            .await;
    }

    /// One of the batches this step holds has an answer for each of its rows.
    fn let_go_of_a_batch(&mut self) {
        self.in_hand = self
            .in_hand
            .checked_sub(1)
            .verified("the step counted each batch it holds before it answered the first of them");
    }

    /// Fails what the emitter gave up: every unresolved row of a given-up batch with an
    /// `unavailable` message error naming the latest failure, and the rows a connector staged for a
    /// commit it gave up as a batch failure, since the host no longer holds
    /// those rows and the failure names none of them. A drop that arrives meanwhile releases as done
    /// everything not failed yet.
    async fn fail_given_up(&mut self, given_up: GivenUpWork) {
        let GivenUpWork {
            batches,
            staged,
            message,
            external_code,
        } = given_up;
        let staged_commits = u64::from(!staged.is_empty());
        let batch_count: u64 = batches.len().arch_into();
        let units = batch_count
            .checked_add(staged_commits)
            .assured("a give-up counts the batches one emitter buffer held, and one commit");
        self.interactions.record_give_ups(units);
        self.in_hand = units;
        for batch in batches {
            self.fail_unresolved_rows(
                batch,
                message.clone(),
                EmitterBatchFailure::GIVEN_UP,
                external_code.clone(),
            )
            .await;
            self.let_go_of_a_batch();
        }
        // The rest of this is one step without a wait, so nothing cuts the staged rows' failure.
        self.in_hand = 0;
        if self.node_drop.is_requested() {
            for rows in &staged {
                self.node_drop.count_released(rows.release_as_done());
            }
            return;
        }
        if self.cut_report.keeps_failures() {
            for rows in &staged {
                self.cut_report.count_kept_failures(rows.rows());
                rows.reject(message.clone());
            }
            return;
        }
        if !staged.is_empty() {
            let error = Report::new(EmitterRuntimeError::CommitGivenUp).attach_printable(message);
            self.runtime.handle_batch_failure_for_staged_acks(
                self.domain,
                &NodeRef::new(ModelKind::Emitter, self.emitter),
                &staged,
                MessageErrorClass::UNAVAILABLE,
                &error,
            );
        }
    }

    /// Sends every row of `batch` an earlier attempt left unresolved to the emitter's error arms,
    /// each with the class and operation of `failure`, `reason` as its message and `external_code`
    /// as the outside system's code. A batch that can no longer name those rows fails as a whole,
    /// refusing only the acknowledgements it still owes: a row an earlier attempt resolved keeps
    /// its answer. Once the emitter's drop is requested no further row fails: the row an arm still
    /// held and every unresolved row behind it are released as done.
    async fn fail_unresolved_rows(
        &mut self,
        batch: EmitterPublishBatch,
        reason: String,
        failure: EmitterBatchFailure,
        external_code: Option<ExternalErrorCode>,
    ) {
        // The rows an earlier attempt delivered are sent, and this is the last time the emitter
        // holds them, so they are counted before the rest follow the error arms.
        if let Some(report) = batch.delivered_report() {
            self.observe_sent(&report);
        }
        if self.node_drop.is_requested() {
            self.node_drop
                .count_released(batch.release_unresolved_as_done());
            return;
        }
        if self.cut_report.keeps_failures() {
            self.cut_report
                .count_kept_failures(batch.unresolved_messages());
            batch.fail_owed(&reason);
            return;
        }
        let execution_now = batch.execution_now();
        // Every unresolved row's error route reads the source row and state the emitter kept for
        // it, which the batch can name only while it still holds its rows.
        let inputs = match batch.unresolved_row_inputs() {
            Ok(inputs) => inputs,
            Err(error) => {
                self.report_batch_failure(
                    batch.owed_acks(),
                    MessageErrorClass::INTERNAL,
                    &error.change_context(EmitterRuntimeError::SplitFailedBatch {
                        publish_failure: reason,
                    }),
                );
                return;
            }
        };
        let messages = match batch.into_failed_messages() {
            Ok(messages) => messages,
            Err(failure) => {
                self.report_batch_failure(
                    failure.owed.iter(),
                    MessageErrorClass::INTERNAL,
                    &failure
                        .error
                        .change_context(EmitterRuntimeError::SplitFailedBatch {
                            publish_failure: reason,
                        }),
                );
                return;
            }
        };
        let mut outcomes = self.interactions.record_outcomes();
        for (message, input) in messages.into_iter().zip(inputs) {
            nervix_primitives::task::consume_budget().await;
            // A row an earlier attempt resolved has no input, and the failure leaves it alone.
            let Some(RejectedRecordInput {
                record,
                partial_output,
                materialized_state,
            }) = input
            else {
                continue;
            };
            if self.node_drop.is_requested() {
                self.node_drop.release_shares([&message.acks]);
                continue;
            }
            let mut error = raised_message_error(
                execution_now,
                failure.class,
                reason.clone(),
                failure.operation,
                None,
                std::iter::empty(),
            );
            error.external_code = external_code.clone();
            let outcome = self
                .runtime
                .handle_structured_message_error_until_dropped(
                    MessageErrorHandling {
                        routing: Some(&self.error_routing.load()),
                        domain: self.domain,
                        node_kind: ModelKind::Emitter,
                        node: self.node,
                        arms: Some(ErrorArmsSite::Node),
                        message: RelayMessage { record, ..message },
                        error,
                        partial_output,
                        materialized_state,
                        ingest_metadata: None,
                        execution_now,
                    },
                    self.node_drop.requested(),
                )
                .await;
            if outcome == MessageErrorOutcome::Dropped {
                // The handling released its row's shares itself.
                self.node_drop.count_released(1);
                continue;
            }
            outcomes.fail();
        }
    }

    /// Report a failure that no single message owns, and refuse the acknowledgments the failed
    /// work was holding with it.
    fn report_batch_failure<'a, C: error_stack::Context>(
        &self,
        acks: impl IntoIterator<Item = &'a AckSet>,
        class: MessageErrorClass,
        error: &Report<C>,
    ) {
        self.runtime.handle_batch_failure_for_acks(
            self.domain,
            &NodeRef::new(ModelKind::Emitter, self.emitter),
            acks,
            class,
            error,
        );
    }

    /// Deliver the message errors a plan recorded, one for each row its program rejected. A drop
    /// that arrives meanwhile releases as done every row not finished yet; the rows the program
    /// kept stay the caller's.
    async fn deliver_planned_message_errors(&mut self, errors: Vec<PlannedMessageError>) {
        if errors.is_empty() {
            return;
        }
        self.runtime
            .handle_planned_message_errors_until_dropped(
                &self.error_routing.load(),
                self.domain,
                NodeRef::new(ModelKind::Emitter, self.emitter),
                errors,
                &mut self.node_drop,
            )
            .await;
    }

    /// Prepares one resolved batch for publication: filters it, evaluates its ordering groups,
    /// runs its route and evaluates its envelopes.
    ///
    /// `None` means nothing is left to publish: every row was answered. Each wait on the way ends at
    /// the emitter's drop, and the step that waited releases as done the rows it still holds, so a
    /// row an earlier step answered is never answered again. A step that ended before the drop was
    /// requested hands its rows to the next, whose wait then ends at once, or to the loop, which
    /// buffers them.
    async fn prepare_resolved(
        &mut self,
        input_relay: &RelayName,
        resolved: ResolvedEmitterInput,
    ) -> Option<EmitterPublishBatch> {
        let ResolvedEmitterInput {
            batch,
            materialized_values,
            execution_now,
        } = resolved;

        let batch = self
            .filter_source_batch(input_relay, batch, &materialized_values, execution_now)
            .await?;

        // Ordering groups are evaluated over the filtered source batch and stay indexed by source
        // row, so the filter map below can hand every published row the group its own input
        // produced. A row that cannot produce one keeps its reason and is rejected at the send;
        // only a failure of the whole evaluation drops the batch here.
        let OrderedEmitterInput {
            batch,
            groups: ordering_groups,
        } = self
            .evaluate_ordering_groups(input_relay, batch, &materialized_values, execution_now)
            .await?;

        let Some(filter_map) = self.filter_map else {
            // Without a filter map every source row publishes as it arrived, so the groups
            // already align with the batch row for row, and each row is its own envelope input.
            let publish_batch = self.published(EmitterPublishBatch::from_input(
                input_relay.clone(),
                batch,
                execution_now,
            ));
            let publish_batch = self
                .with_envelopes(
                    publish_batch,
                    EnvelopeInput::Published,
                    &materialized_values,
                    execution_now,
                )
                .await?;
            let publish_batch = self.with_ordering_groups(publish_batch, ordering_groups)?;
            return self.with_error_route_inputs(publish_batch, None, &materialized_values);
        };

        // The envelope of any emitter whose route constructs its records, and the error route of
        // such an emitter once a kept record fails after its route ran, read the original source
        // record of every finalized record the route keeps, and the route consumes the source
        // batch.
        let reads_source_records = self.envelope.is_some() || self.keeps_error_route_inputs();
        let source_records = match (reads_source_records, filter_map.codec_route) {
            (true, true) => Some(SourceRecords::of(&batch)),
            (true, false) | (false, _) => None,
        };
        let plan = self
            .run_route(filter_map, batch, &materialized_values, execution_now)
            .await?;

        self.deliver_planned_message_errors(plan.message_errors)
            .await;

        // A plan that kept no row has no batch to publish, and the rows it rejected have just
        // been reported.
        let batch = plan.batch?;
        let publish_batch =
            match EmitterPublishBatch::new(input_relay.clone(), batch, plan.headers, execution_now)
            {
                Ok(publish_batch) => self.published(publish_batch),
                Err(error) => {
                    self.report_publish_batch_error(error);
                    return None;
                }
            };
        let envelope_input = match &source_records {
            Some(records) => EnvelopeInput::Source {
                records,
                rows: &plan.source_rows,
            },
            // A route without a codec only filters, so the rows it keeps are source records.
            None => EnvelopeInput::Published,
        };
        let publish_batch = self
            .with_envelopes(
                publish_batch,
                envelope_input,
                &materialized_values,
                execution_now,
            )
            .await?;

        // The plan reports the source row of every output row in output order, so selecting the
        // source groups through it keeps each published row with the group its own input
        // produced.
        let selected_groups = match ordering_groups {
            None => None,
            Some(groups) => match groups.select(&plan.source_rows) {
                Ok(selected) => Some(selected),
                Err(error) => {
                    self.report_publish_batch_error(error);
                    return None;
                }
            },
        };
        let publish_batch = self.with_ordering_groups(publish_batch, selected_groups)?;
        // The same order names the source row the route built every published row from.
        let built_from =
            source_records.map(|records| RouteSourceRows::new(records, plan.source_rows));
        self.with_error_route_inputs(publish_batch, built_from, &materialized_values)
    }

    /// `publish_batch` with its rows published as the emitter declares its body: without one for
    /// an emitter declared `WITHOUT BODY`.
    fn published(&self, publish_batch: EmitterPublishBatch) -> EmitterPublishBatch {
        match self.without_body {
            true => publish_batch.published_without_body(),
            false => publish_batch,
        }
    }

    /// Whether the emitter keeps, with every batch it buffers, what its error arms read of a row
    /// once the row fails after the emitter's route ran. Only an arm that sends to an error relay,
    /// or whose condition tests more than the error, reads a row.
    fn keeps_error_route_inputs(&self) -> bool {
        self.error_arms_read_rows
    }

    /// `publish_batch` with what the error route of each of its rows reads once the row fails after
    /// the emitter's route ran, when the emitter keeps it: `built_from`, the source rows the route
    /// built the published rows from when it built them, and the materialized state of
    /// `materialized_values` the batch was admitted with.
    fn with_error_route_inputs(
        &self,
        publish_batch: EmitterPublishBatch,
        built_from: Option<RouteSourceRows>,
        materialized_values: &HashMap<String, RuntimeValue>,
    ) -> Option<EmitterPublishBatch> {
        if !self.keeps_error_route_inputs() {
            return Some(publish_batch);
        }
        let inputs = ErrorRouteInputs::new(
            built_from,
            relay_state_snapshot_from_side_inputs(materialized_values),
        );
        self.keep_error_route_inputs(publish_batch, inputs)
    }

    /// `publish_batch` keeping `inputs` for its error route, unless they name nothing its rows do
    /// not hold themselves.
    fn keep_error_route_inputs(
        &self,
        publish_batch: EmitterPublishBatch,
        inputs: ErrorRouteInputs,
    ) -> Option<EmitterPublishBatch> {
        if inputs.is_empty() {
            return Some(publish_batch);
        }
        match publish_batch.with_error_route_inputs(inputs) {
            Ok(publish_batch) => Some(publish_batch),
            Err(error) => {
                self.report_publish_batch_error(error);
                None
            }
        }
    }

    /// `publish_batch` with the ordering group of each of its rows, when the emitter declares one.
    fn with_ordering_groups(
        &self,
        publish_batch: EmitterPublishBatch,
        groups: Option<OrderingGroups>,
    ) -> Option<EmitterPublishBatch> {
        let Some(groups) = groups else {
            return Some(publish_batch);
        };
        match publish_batch.with_ordering_groups(groups) {
            Ok(publish_batch) => Some(publish_batch),
            Err(error) => {
                self.report_publish_batch_error(error);
                None
            }
        }
    }

    /// Report a batch whose rows, headers, and ordering groups stopped agreeing. They are checked
    /// while building the same batch, so any one of them failing is the same failure to report.
    fn report_publish_batch_error(&self, error: Report<EmitterRuntimeError>) {
        self.report_batch_failure(
            std::iter::empty::<&AckSet>(),
            MessageErrorClass::INTERNAL,
            &error.change_context(EmitterRuntimeError::BuildPublishBatch),
        );
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod drop_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod stopping_tests;

#[cfg(all(test, feature = "shuttle"))]
mod flush_policy_shuttle_tests;
