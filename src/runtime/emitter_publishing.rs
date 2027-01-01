//! Publishing an emitter's buffered work through its connector.
//!
//! Layer: data plane.
//! - **Owns.** Whether the emitter holds an open connector, flushing its buffer through that
//!   connector on its cadence, a retry or a drain, the commit cadence of what the connector staged
//!   and committing it, the fault-injection checks and stop deadline that bound every attempt, and
//!   delivering the message errors of the rows a write rejected.
//! - **Depends on.** The emitter's buffer and retry schedule, the composition root that opens its
//!   connector, the connector contract's lifecycle hooks and outcomes, and the node's
//!   message-error handling.
//! - **Must not know.** Which emitter crate a connector comes from, how its input is encoded or
//!   mapped, or how the emitter task receives its input.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;
use error_stack::ResultExt as _;
use nervix_connector::{
    AnsweredRowWrite, EmitterFinish, EmitterFinishResult, EmitterLifecycle, EmitterRecordPosition,
    EmitterStagedCommit, EmitterWriteError, PerRecordOutcome, PerRecordOutcomeParts,
    RejectedEmitterMember, RowRequestOutcome, RowRequestOutcomeParts, RowRequestWriteEnd,
    RowWriteOutcome, RowWriteOutcomeParts, measure_client_capacity_wait,
    physical_time::PhysicalDeadline,
};
use nervix_models::{ConnectorKind, ConnectorOutcome, ExternalErrorCode};

use super::{
    emitter_retry::EmitterGiveUp, emitter_supervision::EmitterConfirmationWaitGuard,
    internal_batch::GiveUpClock, *,
};

pub(super) struct EmitterPublishControl<'a> {
    pub(super) fault_injection: &'a ConfiguredFaultInjection,
    pub(super) shutdown_rx: &'a mut watch::Receiver<bool>,
    pub(super) stop_rx: &'a mut watch::Receiver<Option<Instant>>,
    pub(super) backoff: &'a mut RuntimeReconnectBackoff,
    /// The emitter's `GIVE UP AFTER`, which every retry inside a publish call honours and which
    /// keeps the work it gives up for the task to deliver once the call returns.
    pub(super) give_up: &'a mut EmitterGiveUp,
}

/// The existing retry decision accompanies the publish it selects, including drain retries.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EmitterPublishAttemptKind {
    Initial,
    Retry,
}

impl EmitterPublishAttemptKind {
    pub(super) fn from_retry(retry: bool) -> Self {
        match retry {
            true => Self::Retry,
            false => Self::Initial,
        }
    }
}

async fn await_until_emitter_stop_deadline<T>(
    stop_rx: &mut watch::Receiver<Option<Instant>>,
    future: impl std::future::Future<Output = T>,
) -> Result<T, ()> {
    tokio::pin!(future);
    loop {
        nervix_primitives::task::consume_budget().await;
        let stop_deadline = *stop_rx.borrow();
        if let Some(deadline) = stop_deadline {
            return nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::timeout_at(deadline, &mut future)
            )
            .await
            .map_err(|_| ());
        }
        nervix_primitives::select! {
            output = &mut future => return Ok(output),
            changed = stop_rx.changed() => {
                if changed.is_err() {
                    return Ok(future.await);
                }
            }
        }
    }
}

fn emitter_stop_deadline_elapsed() -> Report<EmitterRuntimeError> {
    Report::new(EmitterRuntimeError::StopDeadlineElapsed)
        .attach_printable("emitter stop deadline elapsed while publishing or retrying")
}

/// How the backoff an emitter waits out inside a flush or a commit ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InlineBackoffEnd {
    /// The next attempt is due, or the emitter gives up what it retries.
    Due,
    /// The emitter's task is shutting down.
    ShutDown,
    /// The domain began to stop. Its drain waits for no record a retry holds, so what is left goes
    /// to the retry schedule of the emitter's task, and the task answers the drain and takes its
    /// input meanwhile.
    DomainStopping,
}

/// Why the host is asking an emitter to publish what it staged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmitterCommitReason {
    /// Only the commit cadence of what the emitter staged, or the emitter reaching its size boundary,
    /// releases it.
    Cadence,
    /// A retry publishes everything staged, and a shutdown that cuts its backoff short leaves the
    /// rest for the attempt after it.
    Retry,
    /// A drain publishes everything staged, and a shutdown that cuts its backoff short fails it.
    Drain,
}

impl EmitterCommitReason {
    fn forces_commit(self) -> bool {
        match self {
            Self::Cadence => false,
            Self::Retry | Self::Drain => true,
        }
    }

    /// This reason once an attempt has already started committing, which every further attempt
    /// finishes whatever the cadence says.
    fn forced(self) -> Self {
        match self {
            Self::Cadence => Self::Retry,
            Self::Retry => Self::Retry,
            Self::Drain => Self::Drain,
        }
    }
}

#[derive(Debug)]
pub(super) struct RejectedEmitterRecord {
    pub(super) position: EmitterRecordPosition,
    error: RejectedEmitterError,
}

/// A rejection owns one error body; a structured error already owns its display message. Either way
/// its class belongs to the `REJECTED` group, which the emitter's rejection counter is labelled by.
#[derive(Debug)]
enum RejectedEmitterError {
    /// A rejection whose message the host names, and whose operation its batch's failing step
    /// supplies.
    Message {
        class: RejectedErrorClass,
        reason: String,
    },
    Structured(RaisedMessageError<RejectedErrorClass>),
}

impl RejectedEmitterRecord {
    pub(super) fn message(
        position: EmitterRecordPosition,
        class: RejectedErrorClass,
        reason: String,
    ) -> Self {
        Self {
            position,
            error: RejectedEmitterError::Message { class, reason },
        }
    }

    pub(super) fn structured(
        position: EmitterRecordPosition,
        error: RaisedMessageError<RejectedErrorClass>,
    ) -> Self {
        Self {
            position,
            error: RejectedEmitterError::Structured(error),
        }
    }

    /// A member a connector or a payload preparation rejected, with the class it named.
    pub(super) fn member(
        position: EmitterRecordPosition,
        error: RaisedMessageError<RejectedErrorClass>,
    ) -> Self {
        Self::structured(position, error)
    }

    /// The class the record's message error carries and its rejection is counted under.
    pub(super) fn class(&self) -> RejectedErrorClass {
        match &self.error {
            RejectedEmitterError::Message { class, .. } => *class,
            RejectedEmitterError::Structured(error) => error.class,
        }
    }

    #[cfg(test)]
    pub(super) fn structured_error(&self) -> Option<&RaisedMessageError<RejectedErrorClass>> {
        match &self.error {
            RejectedEmitterError::Message { .. } => None,
            RejectedEmitterError::Structured(error) => Some(error),
        }
    }

    fn into_error(
        self,
        execution_now: Timestamp,
        operation: MessageErrorOperation,
    ) -> RaisedMessageError {
        match self.error {
            RejectedEmitterError::Structured(error) => error.widen(),
            RejectedEmitterError::Message { class, reason } => raised_message_error(
                execution_now,
                MessageErrorClass::from(class),
                reason,
                operation,
                None,
                std::iter::empty(),
            ),
        }
    }
}

/// What the message error of a record rejected after its batch was admitted reads besides the
/// error itself.
pub(super) struct RejectedRecordInput {
    /// The record the error handler reads as `input`.
    pub(super) record: RuntimeRow,
    /// The attempted output the error handler reads as `partial_output`, when there is one.
    pub(super) partial_output: Option<RuntimeRecordBatch>,
    /// The materialized state the error handler reads.
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
}

pub(super) type EmitterPublishResult = Result<Option<PublishReport>, EmitterPublishFailure>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmitterPublishBatchOwner {
    Caller,
    Buffer,
    Connector,
}

pub(super) struct EmitterPublishFailure {
    error: Report<EmitterRuntimeError>,
    batch_owner: EmitterPublishBatchOwner,
}

impl EmitterPublishFailure {
    pub(super) fn retry_cause(&self) -> EmitterRetryCause {
        let commit = self.error.frames().any(|frame| {
            matches!(
                frame.downcast_ref::<EmitterWriteError>(),
                Some(EmitterWriteError::Commit { .. })
            )
        });
        if commit {
            EmitterRetryCause::Commit
        } else {
            self.error.current_context().retry_cause()
        }
    }
    pub(super) fn caller(error: Report<EmitterRuntimeError>) -> Self {
        Self {
            error,
            batch_owner: EmitterPublishBatchOwner::Caller,
        }
    }

    pub(super) fn buffer(error: Report<EmitterRuntimeError>) -> Self {
        Self {
            error,
            batch_owner: EmitterPublishBatchOwner::Buffer,
        }
    }

    fn connector(error: Report<EmitterRuntimeError>) -> Self {
        Self {
            error,
            batch_owner: EmitterPublishBatchOwner::Connector,
        }
    }

    pub(super) fn error(&self) -> &Report<EmitterRuntimeError> {
        &self.error
    }

    /// Whether the emitter's buffer never took the batch the attempt was given.
    pub(super) fn leaves_batch_with_caller(&self) -> bool {
        self.batch_owner == EmitterPublishBatchOwner::Caller
    }

    pub(super) fn into_parts(self) -> (Report<EmitterRuntimeError>, EmitterPublishBatchOwner) {
        (self.error, self.batch_owner)
    }

    pub(super) fn drain_failed_batches(
        self,
        current: &mut Option<EmitterPublishBatch>,
        buffer: &mut EmitterBatchBuffer,
    ) -> (Report<EmitterRuntimeError>, Vec<EmitterPublishBatch>) {
        let batches = match self.batch_owner {
            EmitterPublishBatchOwner::Caller => {
                let mut batches = buffer.drain_pending();
                batches.extend(current.take());
                batches
            }
            EmitterPublishBatchOwner::Buffer => {
                current.take();
                buffer.drain_pending()
            }
            EmitterPublishBatchOwner::Connector => {
                current.take();
                Vec::new()
            }
        };
        (self.error, batches)
    }
}

/// A connector as the emitter task drives it, whichever emitter contract it implements.
///
/// The composition root pairs every connector with what the host prepares its input with, so the
/// task neither names an emitter crate nor learns which contract an emitter implements. The task makes one
/// call per flush, and the connector receives one virtual call per batch, never one per row, except
/// an HTTP emitter's, which receives one per request, since each is an exchange of its own.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained emitter host invokes publication, retry, acknowledgement and \
                  commit callbacks"
    )
)]
pub(super) trait EmitterConnector: Send {
    /// The hooks through which the host drives the connector's lifecycle, which both emitter
    /// contracts share.
    fn lifecycle(&self) -> &dyn EmitterLifecycle;

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle;

    /// Prepares every batch the emitter released for this connector's contract and writes it,
    /// together with the batch payloads earlier attempts retained.
    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()>;
}

/// This emitter's connector, as its last attempt to open one left it.
pub(super) enum EmitterConnectorState {
    /// The connector this emitter publishes through.
    Open(OpenEmitterConnector),
    /// No connector could be opened, for this reason. The emitter retries on its declared
    /// backoff, and until then a publish attempt fails as one without a client.
    Unavailable {
        reason: String,
        /// The outside system's own code, when the failure to open carried one.
        external_code: Option<ExternalErrorCode>,
        retry_open: Option<EmitterRetryKind>,
    },
}

/// A connector the emitter holds open, and the commit cadence the host measures for what it staged.
///
/// The cadence belongs to the rows this connector staged, so a connector opened in its place,
/// which has staged nothing, starts without one.
pub(super) struct OpenEmitterConnector {
    connector: Box<dyn EmitterConnector>,
    lifecycle: super::emitter_lifecycle::EmitterLifecycleState,
    resume_failure: Option<EmitterResumeFailure>,
    /// The `COMMIT EACH` deadline of the staged rows, armed by the first cadence check that finds
    /// them staged and cleared once the connector holds nothing.
    commit_cadence: BranchBufferTimer,
    /// When the emitter gives up committing what the connector staged: its `GIVE UP AFTER` from the
    /// first failed commit attempt since the last one that published everything staged.
    staged_give_up: GiveUpClock,
}

struct EmitterResumeFailure {
    reason: String,
    /// The outside system's own code, when the connector attached one to the failure.
    external_code: Option<ExternalErrorCode>,
    retry_kind: EmitterRetryKind,
    wait: Duration,
}

impl EmitterResumeFailure {
    fn from_report(error: &Report<EmitterRuntimeError>) -> Self {
        Self {
            reason: emitter_error_message(error),
            external_code: super::emitter_retry::emitter_external_code(error),
            retry_kind: EmitterRetryKind::publish(error),
            wait: super::emitter_retry::emitter_resume_wait(error),
        }
    }
}

/// The owning emitter's stop-drain answer, kept distinct from a missing host-bound answer.
pub(super) enum EmitterStopDrainOutcome {
    Finished {
        report: Option<PublishReport>,
        finished: EmitterFinish,
    },
    Failed(Report<EmitterRuntimeError>),
    DeadlineElapsed,
}

impl EmitterConnectorState {
    pub(super) fn retry_cause(&self) -> EmitterRetryCause {
        if self.unavailable_reason().is_some() {
            EmitterRetryCause::Connect
        } else {
            EmitterRetryCause::Publish
        }
    }
    /// Resolves the host's label once from the opened connector's declaration. Before a
    /// connector can open, its decided entity supplies the initialization diagnostic label.
    pub(super) fn connector_label(&self, planned: &str) -> String {
        match self {
            Self::Open(open) => open.connector.lifecycle().kind().connector().to_string(),
            Self::Unavailable { .. } => planned.to_string(),
        }
    }

    /// Drains by the stop deadline, then receives the emitter's own deadline outcome.
    pub(super) async fn drain_for_stop(
        &mut self,
        label: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        deadline: Instant,
        kind: EmitterPublishAttemptKind,
    ) -> EmitterStopDrainOutcome {
        self.retain_after_stop_failure();
        let drained = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                deadline,
                self.flush_all(label, context, control, buffer, kind),
            )
        )
        .await;
        let report = match drained {
            Ok(Ok(report)) => report,
            Ok(Err(error)) => return EmitterStopDrainOutcome::Failed(error),
            Err(_) => return EmitterStopDrainOutcome::DeadlineElapsed,
        };
        // The emitter's finish answers by the deadline it is given, which bounds it; the host
        // waits for that answer, with no limit of its own, and judges it against the deadline.
        match self.finish_transport(context, deadline).await {
            Ok(finished) if Instant::now() <= deadline => {
                EmitterStopDrainOutcome::Finished { report, finished }
            }
            Err(error) => {
                self.retain_after_stop_failure();
                let description = error.current_context().to_string();
                EmitterStopDrainOutcome::Failed(
                    error
                        .change_context(EmitterRuntimeError::FinishTransport)
                        .attach_printable(description),
                )
            }
            // The finish answered after its deadline.
            Ok(_) => {
                self.retain_after_stop_failure();
                EmitterStopDrainOutcome::DeadlineElapsed
            }
        }
    }

    /// Gives up staged rows once their retry limit expires. A drop can end the cleanup, leaving
    /// the connector to release its staged rows and returning `None` to the task.
    pub(super) async fn give_up_staged_until_drop(
        &mut self,
        give_up: &mut EmitterGiveUp,
        buffer: &mut EmitterBatchBuffer,
        node_drop: &NodeDrop,
    ) -> Option<bool> {
        if !self.staged_give_up().has_run_out() {
            return Some(false);
        }
        let abandonment = std::pin::pin!(self.give_up_staged_if_due(give_up, buffer));
        node_drop.cut(abandonment).await
    }

    /// Gives up staged rows once their retry limit expires as part of an attempt whose caller
    /// already ends its waits at a drop.
    async fn give_up_staged_if_due(
        &mut self,
        give_up: &mut EmitterGiveUp,
        buffer: &mut EmitterBatchBuffer,
    ) -> bool {
        match self {
            Self::Open(open) => open.give_up_staged_if_due(give_up, buffer).await,
            Self::Unavailable { .. } => false,
        }
    }

    /// When the emitter gives up committing what the open connector staged.
    pub(super) fn staged_give_up(&self) -> GiveUpClock {
        match self {
            Self::Open(open) => open.staged_give_up,
            Self::Unavailable { .. } => GiveUpClock::NotStarted,
        }
    }

    /// The state of an emitter whose connector just opened and has staged nothing yet.
    pub(super) fn opened(connector: Box<dyn EmitterConnector>) -> Self {
        Self::Open(OpenEmitterConnector {
            connector,
            lifecycle: super::emitter_lifecycle::EmitterLifecycleState::new(true),
            resume_failure: None,
            commit_cadence: BranchBufferTimer::default(),
            staged_give_up: GiveUpClock::NotStarted,
        })
    }

    /// Opens this emitter's connector, unless its task is told to stop first.
    pub(super) async fn open_until_cancelled(
        plan: &EmitterStartPlan,
        context: &EmitterConnectorContext,
        input_schema: &CompiledSchema,
        output_schema: &Arc<CompiledSchema>,
        codec: Option<&Arc<CompiledCodec>>,
        work_cancel_rx: &mut watch::Receiver<bool>,
    ) -> Self {
        let mut connector = nervix_primitives::select! {
            biased;
            _ = wait_for_emitter_work_cancel(work_cancel_rx) => Self::Unavailable {
                reason: "emitter connector initialization canceled while stopping".to_string(),
                external_code: None,
                retry_open: None,
            },
            connector = Self::open(plan, context, input_schema, output_schema, codec) => connector,
        };
        if let Self::Open(open) = &mut connector {
            open.lifecycle = super::emitter_lifecycle::EmitterLifecycleState::new(false);
            connector
                .resume_until_cancelled(context, work_cancel_rx)
                .await
                .discarded("the retained connector records its resume failure for the host retry");
        }
        connector
    }

    /// Opens this emitter's connector through the composition root, reporting a connector that
    /// could not be opened as this emitter's initialization failure.
    async fn open(
        plan: &EmitterStartPlan,
        context: &EmitterConnectorContext,
        input_schema: &CompiledSchema,
        output_schema: &Arc<CompiledSchema>,
        codec: Option<&Arc<CompiledCodec>>,
    ) -> Self {
        let attempt = context.interactions.begin_open();
        let opened = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "only initial installation or an Unavailable state with no instance enters this \
             constructor; an Open state always retains and resumes its installed instance",
            EmitterConnectorStarter::start(plan, context, input_schema, output_schema, codec)
        )
        .await;
        match opened {
            Ok(connector) => {
                attempt.prepared();
                Self::opened(connector)
            }
            Err(error) => {
                let reason = emitter_error_message(&error);
                context.report_init_error(&plan.label, &reason);
                let refuses_configuration = Self::refuses_configuration(&error);
                let misconfigured = refuses_configuration
                    || error
                        .downcast_ref::<nervix_connector::EmitterOpenError>()
                        .is_some_and(|cause| cause.outcome() == ConnectorOutcome::Misconfiguration);
                let (outcome, kind) = if misconfigured {
                    (
                        EmitterOpenOutcome::Misconfigured,
                        EmitterRetryKind::Misconfigured,
                    )
                } else {
                    (EmitterOpenOutcome::Failed, EmitterRetryKind::Infrastructure)
                };
                attempt.finish(outcome);
                let retry_open = (!refuses_configuration).then_some(kind);
                Self::Unavailable {
                    reason,
                    external_code: super::emitter_retry::emitter_external_code(&error),
                    retry_open,
                }
            }
        }
    }

    /// Whether `error` judged the emitter's configuration, which no later attempt can change, so
    /// the host does not open the emitter again: the connector or the pooled client its host
    /// leased for it refused the configuration, wherever in the typed chain it said so, or the
    /// host refused the connector's configuration itself.
    pub(super) fn refuses_configuration(error: &Report<EmitterRuntimeError>) -> bool {
        let refused_by_connector = error.frames().any(|frame| {
            matches!(
                frame.downcast_ref::<nervix_connector::EmitterOpenError>(),
                Some(nervix_connector::EmitterOpenError::InvalidConfiguration { .. })
            )
        });
        refused_by_connector
            || error.current_context() == &EmitterRuntimeError::InvalidConnectorConfig
    }

    /// The wake that releases this emitter's buffered work on its own flush cadence and its
    /// emitter's staged work on its commit cadence.
    pub(super) fn cadence_wake(
        &self,
        clock: &DomainClock,
        buffer: &EmitterBatchBuffer,
    ) -> RuntimeWake {
        let wake = match buffer.deadline() {
            Some(deadline) => RuntimeWake::never().with_buffer(clock, deadline),
            None => RuntimeWake::never(),
        };
        match self.commit_cadence_deadline() {
            Some(deadline) => wake.with_buffer(clock, deadline),
            None => wake,
        }
    }

    /// When the commit cadence of the rows this emitter staged ends, once a cadence check armed it.
    fn commit_cadence_deadline(&self) -> Option<BranchBufferDeadline> {
        match self {
            Self::Open(open) => open.commit_cadence.deadline(),
            Self::Unavailable { .. } => None,
        }
    }

    /// The domain time the commit cadence of the staged rows ends at, once a cadence check armed
    /// it.
    #[cfg(test)]
    fn commit_cadence_due_at(&self) -> Option<Timestamp> {
        let deadline = self.commit_cadence_deadline()?;
        match deadline {
            BranchBufferDeadline::Logical(deadline) => Some(deadline.due_at()),
            BranchBufferDeadline::Physical(_) => None,
        }
    }

    /// How many messages this emitter staged out of the host's buffer and has not published yet.
    pub(super) fn staged_messages(&self) -> u64 {
        match self {
            Self::Open(open) => open.connector.lifecycle().staged_messages(),
            Self::Unavailable { .. } => 0,
        }
    }

    /// Whether the open connector currently retains unsettled connector-local state for an
    /// ambiguous delivery that must settle or be given up before the connector is replaced in
    /// place.
    pub(super) fn has_unsettled_delivery(&self) -> bool {
        match self {
            Self::Open(open) => open.connector.lifecycle().has_unsettled_delivery(),
            Self::Unavailable { .. } => false,
        }
    }

    /// Releases as done every message the open connector staged and has not committed, as the
    /// drop that destroys the emitter does, and answers how many they were.
    pub(super) fn release_staged_as_done(&mut self) -> u64 {
        match self {
            Self::Open(open) => open.connector.lifecycle_mut().release_staged_as_done(),
            Self::Unavailable { .. } => 0,
        }
    }

    pub(super) fn unavailable_reason(&self) -> Option<&str> {
        match self {
            Self::Open(open) => open
                .resume_failure
                .as_ref()
                .map(|failure| failure.reason.as_str()),
            Self::Unavailable { reason, .. } => Some(reason.as_str()),
        }
    }

    /// The outside system's own code for what keeps the connector from publishing, where it gave
    /// one.
    pub(super) fn unavailable_code(&self) -> Option<ExternalErrorCode> {
        match self {
            Self::Open(open) => open
                .resume_failure
                .as_ref()
                .and_then(|failure| failure.external_code.clone()),
            Self::Unavailable { external_code, .. } => external_code.clone(),
        }
    }

    pub(super) fn retries_installation(&self) -> bool {
        matches!(
            self,
            Self::Unavailable {
                retry_open: Some(_),
                ..
            }
        )
    }

    fn retain_after_stop_failure(&mut self) {
        if let Self::Open(open) = self {
            open.lifecycle.retain_after_stop_failure();
        }
    }

    pub(super) fn record_unfinished_ending(&mut self) {
        if let Self::Open(open) = self {
            open.lifecycle.record_unfinished_ending();
        }
    }

    pub(super) fn installation_retry_delay(
        &self,
        backoff: &mut RuntimeReconnectBackoff,
    ) -> Duration {
        let resume_wait = match self {
            Self::Open(open) => open.resume_failure.as_ref().map(|failure| failure.wait),
            Self::Unavailable { .. } => None,
        };
        backoff
            .take_next_delay()
            .max(resume_wait.unwrap_or_default())
    }

    pub(super) fn installation_retry_kind(&self) -> EmitterRetryKind {
        match self {
            Self::Open(open) => match &open.resume_failure {
                Some(failure) => failure.retry_kind,
                None => EmitterRetryKind::Infrastructure,
            },
            Self::Unavailable { retry_open, .. } => {
                retry_open.unwrap_or(EmitterRetryKind::Infrastructure)
            }
        }
    }

    fn needs_resume(&mut self) -> bool {
        match self {
            Self::Open(open) => open.lifecycle.needs_resume(open.connector.lifecycle_mut()),
            Self::Unavailable { .. } => false,
        }
    }

    /// Reacquires the retained transport; cancellation never drops its owner or staged work.
    pub(super) async fn resume_until_cancelled(
        &mut self,
        context: &EmitterConnectorContext,
        work_cancel_rx: &mut watch::Receiver<bool>,
    ) -> EmitterRuntimeResult<()> {
        let resumed = nervix_primitives::select! {
            biased;
            _ = wait_for_emitter_work_cancel(work_cancel_rx) => Err(Report::new(EmitterRuntimeError::ShutdownWhileStalled)),
            resumed = self.resume_transport(context) => resumed,
        };
        // The outer gate owns cancellation; transport failures are recorded before returning.
        if let Err(error) = &resumed
            && error.current_context() == &EmitterRuntimeError::ShutdownWhileStalled
            && let Self::Open(open) = self
        {
            open.resume_failure = Some(EmitterResumeFailure::from_report(error));
        }
        if let Err(error) = &resumed
            && error.current_context() == &EmitterRuntimeError::ResumeMisconfigured
            && let Self::Open(open) = self
        {
            context.report_init_error(
                open.connector.lifecycle().kind().connector().keyword(),
                &emitter_error_message(error),
            );
        }
        resumed
    }

    async fn resume_transport(
        &mut self,
        context: &EmitterConnectorContext,
    ) -> EmitterRuntimeResult<()> {
        let Self::Open(open) = self else {
            return Err(Report::new(EmitterRuntimeError::ConnectorNotInitialized));
        };
        if !open.lifecycle.needs_resume(open.connector.lifecycle_mut()) {
            return Ok(());
        }
        let attempt = context.interactions.begin_open();
        let resumed = open
            .lifecycle
            .resume(open.connector.lifecycle_mut(), context)
            .await;
        let resumed = match resumed {
            Ok(nervix_connector::EmitterResume::Ready) => Ok(()),
            Ok(nervix_connector::EmitterResume::Waiting { retry_after }) => {
                Err(Report::new(EmitterRuntimeError::ConnectorWaiting)
                    .attach(super::emitter_retry::EmitterResumeWait(retry_after)))
            }
            Err(error) => {
                let context =
                    if let ConnectorOutcome::Misconfiguration = error.current_context().outcome() {
                        EmitterRuntimeError::ResumeMisconfigured
                    } else {
                        EmitterRuntimeError::ResumeConnector
                    };
                Err(error.change_context(context))
            }
        };
        let outcome = match &resumed {
            Ok(()) => EmitterOpenOutcome::Succeeded,
            Err(error) if error.current_context().is_misconfiguration() => {
                EmitterOpenOutcome::Misconfigured
            }
            Err(_) => EmitterOpenOutcome::Failed,
        };
        attempt.finish(outcome);
        open.resume_failure = resumed
            .as_ref()
            .err()
            .map(EmitterResumeFailure::from_report);
        resumed
    }

    /// Ends the open connector's instance. A close only ends what the connector holds, never
    /// waiting on its outside system, so it is waited for with no limit of its own.
    pub(super) async fn close_transport(&mut self, context: &EmitterConnectorContext) {
        let Self::Open(open) = self else {
            return;
        };
        let closed = open
            .lifecycle
            .close(open.connector.lifecycle_mut(), context)
            .await;
        if let Err(error) = closed {
            context.report_close_error(
                open.connector.lifecycle().kind(),
                &error.change_context(EmitterRuntimeError::CloseConnector),
            );
        }
    }

    /// Finishes and closes the current connector instance before a live client-mount reload opens
    /// its replacement, leaving the emitter's buffered batches and acknowledgements intact.
    pub(super) async fn finish_and_close_for_reload(
        &mut self,
        context: &EmitterConnectorContext,
        deadline: Instant,
        node_drop: &NodeDrop,
    ) -> bool {
        if matches!(self, Self::Unavailable { .. }) {
            return true;
        }
        let finished = {
            let finish = std::pin::pin!(self.finish_transport(context, deadline));
            node_drop.cut(finish).await
        };
        if finished.is_none() {
            self.record_unfinished_ending();
            self.close_transport(context).await;
            return false;
        }
        self.close_transport(context).await;
        true
    }

    pub(super) fn pending_acks(&self, buffer: &EmitterBatchBuffer) -> EmitterAcknowledgements {
        match self {
            Self::Open(open) => open.pending_acks(buffer),
            Self::Unavailable { .. } => EmitterAcknowledgements::from(buffer.pending_acks()),
        }
    }

    /// Finishes the open connector's transport client by `deadline`. An emitter without an open
    /// connector has no client, so it holds nothing.
    pub(super) async fn finish_transport(
        &mut self,
        context: &EmitterConnectorContext,
        deadline: Instant,
    ) -> EmitterFinishResult {
        let attempt = context.interactions.begin_finish();
        let finished = match self {
            Self::Open(open) => {
                open.lifecycle
                    .finish(open.connector.lifecycle_mut(), deadline)
                    .await
            }
            Self::Unavailable { .. } => Ok(EmitterFinish::NothingHeld),
        };
        let (outcome, unsent) = match &finished {
            Ok(EmitterFinish::NothingHeld) => (EmitterFinishOutcome::NothingHeld, 0),
            Ok(EmitterFinish::Flushed) => (EmitterFinishOutcome::Flushed, 0),
            Err(error) => match error.current_context() {
                nervix_connector::EmitterFinishError::Unsent { records, .. } => {
                    (EmitterFinishOutcome::Unsent, *records)
                }
                nervix_connector::EmitterFinishError::Flush { .. } => {
                    (EmitterFinishOutcome::Failed, 0)
                }
            },
        };
        attempt.finish(outcome, unsent);
        finished
    }

    pub(super) fn reconnect_after(
        &mut self,
        error: &Report<EmitterRuntimeError>,
        context: &EmitterConnectorContext,
    ) -> bool {
        if matches!(
            error.current_context(),
            EmitterRuntimeError::PublishStalled | EmitterRuntimeError::EncodingRefused
        ) {
            return false;
        }
        if let Self::Open(open) = self {
            open.lifecycle.recover(context);
        }
        true
    }

    pub(super) async fn flush_due(
        &mut self,
        label: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        retry: bool,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        let kind = EmitterPublishAttemptKind::from_retry(retry);
        let flushed = if buffer.should_flush(context, retry)? {
            self.flush_buffer(context, control, buffer, kind).await?
        } else {
            None
        };
        let reason = match retry {
            true => EmitterCommitReason::Retry,
            false => EmitterCommitReason::Cadence,
        };
        let committed = self
            .commit_staged(label, context, control, buffer, reason)
            .await?;
        Ok(PublishReport::merge_optional(flushed, committed))
    }

    /// One attempt to publish everything the buffer holds, whatever its cadence, as a force-flush
    /// generation asks. A failure goes back to the task, whose retry schedule publishes the records
    /// again, so the generation completes rather than waiting out its destination inline.
    pub(super) async fn flush_now(
        &mut self,
        label: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        kind: EmitterPublishAttemptKind,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        let flushed = self.flush_buffer(context, control, buffer, kind).await?;
        let committed = self
            .commit_staged(label, context, control, buffer, EmitterCommitReason::Drain)
            .await?;
        Ok(PublishReport::merge_optional(flushed, committed))
    }

    pub(super) async fn flush_all(
        &mut self,
        label: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        mut kind: EmitterPublishAttemptKind,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        let flushed;
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.flush_buffer(context, control, buffer, kind).await {
                Ok(report) => {
                    control.backoff.reset();
                    context.status.clear();
                    flushed = report;
                    break;
                }
                Err(error)
                    if error.current_context() == &EmitterRuntimeError::StopDeadlineElapsed =>
                {
                    return Err(error);
                }
                Err(error) if emitter_publish_error_is_retryable(&error) => {
                    // A stopping domain's drain waits for no record a retry holds. A generation
                    // that began before the domain stopped hands its records to the task's retry
                    // schedule once it has, as the stop's own generations do.
                    if context.clock.is_stopping() {
                        return Err(error);
                    }
                    self.reconnect_after(&error, context);
                    control.give_up.record_failure(buffer, &error);
                    control.give_up.collect(buffer).await;
                    if buffer.is_empty() {
                        // The emitter gave up everything it held, so nothing is left to drain.
                        flushed = None;
                        break;
                    }
                    let reason = emitter_error_message(&error);
                    let EmitterRetryWait { wait, hint } =
                        emitter_retry_wait(control.backoff, &error);
                    let give_up_at = control.give_up.next_deadline(buffer);
                    context.record_retry(
                        reason.clone(),
                        wait,
                        EmitterRetryKind::publish(&error),
                        give_up_at,
                        hint,
                    );
                    context.report_flush_error(label, &reason);
                    let cause = error.current_context().retry_cause();
                    let acks = buffer.pending_acks();
                    let backoff_end =
                        Self::wait_out_backoff(context, control, &acks, cause, wait, give_up_at)
                            .await?;
                    match backoff_end {
                        InlineBackoffEnd::Due => {}
                        InlineBackoffEnd::ShutDown => {
                            return Err(Report::new(EmitterRuntimeError::ShutdownWhileStalled));
                        }
                        InlineBackoffEnd::DomainStopping => return Err(error),
                    }
                    control.give_up.collect(buffer).await;
                    if buffer.is_empty() {
                        flushed = None;
                        break;
                    }
                    kind = EmitterPublishAttemptKind::Retry;
                }
                Err(error) => {
                    context.report_flush_error(label, &emitter_error_message(&error));
                    return Err(error);
                }
            }
        }
        let committed = self
            .commit_staged(label, context, control, buffer, EmitterCommitReason::Drain)
            .await?;
        Ok(PublishReport::merge_optional(flushed, committed))
    }

    /// Takes `batch` into `buffer` and publishes what the buffer's flush policy releases with it.
    ///
    /// The buffer takes the batch as this is called, before the publish is first polled. So whoever
    /// ends the publish, at one of its waits or before it began, finds the batch in the buffer.
    pub(super) fn publish_batch(
        &mut self,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        batch: EmitterPublishBatch,
    ) -> impl std::future::Future<Output = EmitterPublishResult> {
        let releases = buffer
            .push(context, batch)
            .map_err(EmitterPublishFailure::caller);
        async move {
            if !releases? {
                return Ok(None);
            }
            let flushed = self
                .flush_buffer(context, control, buffer, EmitterPublishAttemptKind::Initial)
                .await
                .map_err(EmitterPublishFailure::buffer)?;
            // The write may have reached the emitter's commit boundary, which publishes here rather
            // than waiting for the next wake. Its failure belongs to the emitter: the rows it staged
            // are no longer in this buffer.
            let committed = self
                .commit_staged_once(context, control, buffer, EmitterCommitReason::Cadence)
                .await
                .map_err(EmitterPublishFailure::connector)?;
            Ok(PublishReport::merge_optional(flushed, committed))
        }
    }

    /// Publishes what the emitter staged when its commit boundary is reached, retrying a failed
    /// commit on the emitter's declared backoff while the acknowledgements it holds stay alive.
    /// In a stopping domain it makes one attempt and leaves the retry to the emitter's task.
    async fn commit_staged(
        &mut self,
        label: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        reason: EmitterCommitReason,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        let mut reason = reason;
        loop {
            nervix_primitives::task::consume_budget().await;
            match self
                .commit_staged_once(context, control, buffer, reason)
                .await
            {
                Ok(report) => {
                    control.backoff.reset();
                    context.status.clear();
                    return Ok(report);
                }
                Err(error)
                    if error.current_context() == &EmitterRuntimeError::StopDeadlineElapsed =>
                {
                    return Err(error);
                }
                Err(error) if error.current_context().is_retryable_publish_failure() => {
                    // A stopping domain's drain waits for no commit a retry holds, as it waits for
                    // no such record: the task's retry schedule makes the next attempt.
                    if context.clock.is_stopping() {
                        return Err(error);
                    }
                    self.reconnect_after(&error, context);
                    if self.give_up_staged_if_due(control.give_up, buffer).await {
                        return Ok(None);
                    }
                    let acks = self.pending_acks(buffer);
                    let give_up_at = self.staged_give_up().deadline();
                    let backoff_end = Self::wait_for_commit_retry(
                        label, context, control, &acks, &error, give_up_at,
                    )
                    .await?;
                    match backoff_end {
                        InlineBackoffEnd::Due => {}
                        InlineBackoffEnd::ShutDown => {
                            return match reason {
                                EmitterCommitReason::Drain => {
                                    Err(Report::new(EmitterRuntimeError::ShutdownWhileStalled)
                                        .attach_printable(
                                            "emitter drain stopped while a staged commit remained \
                                             pending",
                                        ))
                                }
                                EmitterCommitReason::Cadence | EmitterCommitReason::Retry => {
                                    Ok(None)
                                }
                            };
                        }
                        InlineBackoffEnd::DomainStopping => return Err(error),
                    }
                    if self.give_up_staged_if_due(control.give_up, buffer).await {
                        return Ok(None);
                    }
                    // An attempt the cadence started keeps retrying whatever is staged, exactly as
                    // the failure it is recovering from was already committing it.
                    reason = reason.forced();
                }
                Err(error) => {
                    context.report_flush_error(label, &emitter_error_message(&error));
                    return Err(error);
                }
            }
        }
    }

    /// One commit attempt, bounded by the emitter's stop deadline and keeping every
    /// acknowledgement the emitter retained alive while the external system confirms it.
    async fn commit_staged_once(
        &mut self,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        reason: EmitterCommitReason,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        if self.staged_messages() != 0 && self.needs_resume() {
            let acks = self.pending_acks(buffer);
            await_until_emitter_stop_deadline(
                control.stop_rx,
                context
                    .remote_ack_timing
                    .keep_alive_while(&acks, self.resume_transport(context)),
            )
            .await
            .map_err(|()| emitter_stop_deadline_elapsed())??;
        }
        match self {
            Self::Open(open) => {
                open.commit_staged_once(context, control, buffer, reason)
                    .await
            }
            Self::Unavailable { .. } => Ok(None),
        }
    }

    async fn flush_buffer(
        &mut self,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        kind: EmitterPublishAttemptKind,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        if buffer.is_empty() {
            return Ok(None);
        }
        let (published, waited) = measure_client_capacity_wait(
            control.give_up.measures_client_wait(),
            self.publish_buffer(context, control, buffer, kind),
        )
        .await;
        buffer.exclude_client_wait(waited);
        published
    }

    async fn publish_buffer(
        &mut self,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        kind: EmitterPublishAttemptKind,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        if self.needs_resume() {
            let acks = self.pending_acks(buffer);
            await_until_emitter_stop_deadline(
                control.stop_rx,
                context
                    .remote_ack_timing
                    .keep_alive_while(&acks, self.resume_transport(context)),
            )
            .await
            .map_err(|()| emitter_stop_deadline_elapsed())??;
        }
        let attempt = context.interactions.begin(EmitterAttemptOperation::Publish);
        if let Err(error) = self.check_fault_injection(context, control) {
            attempt.finish(error.current_context().attempt_outcome());
            return Err(error);
        }
        if kind == EmitterPublishAttemptKind::Retry {
            context
                .interactions
                .record_retried(buffer.unresolved_messages());
        }
        let pending_acks = buffer.pending_acks();
        {
            let _confirmation_wait =
                EmitterConfirmationWaitGuard::begin(&context.confirmation_waits);
            let publish =
                Box::pin(self.publish_buffered_batches(context, buffer.publication_mut()));
            let published = await_until_emitter_stop_deadline(
                control.stop_rx,
                context
                    .remote_ack_timing
                    .keep_alive_while(&pending_acks, publish),
            )
            .await;
            buffer.report_staged_messages(self.staged_messages());
            let published = match published {
                Ok(result) => result,
                Err(()) => Err(emitter_stop_deadline_elapsed()),
            };
            let outcome = match &published {
                Ok(()) => EmitterAttemptOutcome::Succeeded,
                Err(error) => error.current_context().attempt_outcome(),
            };
            if let Err(error) = &published {
                context.record_confirmation_timeout(error);
            }
            attempt.finish(outcome);
            published?;
        }
        // Every buffered row is resolved now, and the rows the emitter delivered are sent, however
        // many attempts delivered them. An emitter that stages what it accepts has not published those
        // rows yet, so its commit counts them as sent and this write counts none.
        let report = buffer.delivered_report();
        buffer.clear();
        Ok(report)
    }

    async fn publish_buffered_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        match self {
            Self::Open(open) => open.connector.publish_batches(context, publication).await,
            Self::Unavailable { .. } => Err(Report::new(
                EmitterRuntimeError::ConnectorNotInitialized,
            )
            .attach_printable(
                "emitter has no initialized emitter client for its configured emitter",
            )),
        }
    }

    fn check_fault_injection(
        &self,
        context: &EmitterConnectorContext,
        control: &EmitterPublishControl<'_>,
    ) -> EmitterRuntimeResult<()> {
        if control
            .fault_injection
            .emitter_should_fail(&context.emitter)
        {
            let reason = format!(
                "fault injector failed emitter '{}'",
                context.emitter.as_str()
            );
            context.runtime.events().report_error(format!(
                "{} in domain '{}'",
                reason,
                context.domain.as_str()
            ));
            warn!(
                domain = context.domain.as_str(),
                emitter = context.emitter.as_str(),
                "fault injector failed emitter publish"
            );
            return Err(Report::new(EmitterRuntimeError::FaultInjected).attach_printable(reason));
        }
        if control
            .fault_injection
            .emitter_should_stall(&context.emitter)
        {
            return Err(Report::new(EmitterRuntimeError::PublishStalled)
                .attach_printable("fault injector stalled emitter publish"));
        }
        // An unavailable client is the one injected fault an emitter recovers from on its own: the
        // publish fails the way an unreachable external system does, and the emitter retries it on
        // its declared backoff until the fault clears.
        if control
            .fault_injection
            .emitter_client_is_unavailable(&context.emitter)
        {
            return Err(Report::new(EmitterRuntimeError::PublishBatch)
                .attach_printable("emitter fault injector returned an unavailable client"));
        }
        Ok(())
    }

    /// Waits out the backoff before the next commit attempt, or until the emitter gives the staged
    /// rows up at `give_up_at`, whichever comes first, keeping `acks` alive meanwhile, and answers
    /// how the wait ended.
    async fn wait_for_commit_retry(
        connector: &str,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        acks: &EmitterAcknowledgements,
        error: &Report<EmitterRuntimeError>,
        give_up_at: Option<PhysicalDeadline>,
    ) -> EmitterRuntimeResult<InlineBackoffEnd> {
        let reason = emitter_error_message(error);
        let wait = control.backoff.take_next_delay();
        context.record_retry(
            reason.clone(),
            wait,
            EmitterRetryKind::commit(error),
            give_up_at,
            None,
        );
        context.report_flush_error(connector, &reason);
        Self::wait_out_backoff(
            context,
            control,
            acks,
            EmitterRetryCause::Commit,
            wait,
            give_up_at,
        )
        .await
    }

    /// Waits `wait` before the next attempt of a flush or a commit, or until the emitter gives up
    /// what it retries at `give_up_at`, keeping `acks` alive meanwhile. A stop of the domain ends
    /// the wait as it begins: until this returns, the emitter's task neither answers the stop's
    /// drain nor takes the input that waits for room.
    async fn wait_out_backoff(
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        acks: &(impl AcknowledgementKeepalive + ?Sized),
        cause: EmitterRetryCause,
        wait: Duration,
        give_up_at: Option<PhysicalDeadline>,
    ) -> EmitterRuntimeResult<InlineBackoffEnd> {
        let backoff = async {
            context.interactions.record_retry(cause, wait);
            nervix_primitives::select! {
                waited = RuntimeReconnectBackoff::wait_duration_with_ack_alive(
                    wait,
                    &context.remote_ack_timing,
                    control.shutdown_rx,
                    acks,
                ) => {
                    if waited {
                        InlineBackoffEnd::Due
                    } else {
                        InlineBackoffEnd::ShutDown
                    }
                }
                () = GiveUpClock::until_run_out(give_up_at) => InlineBackoffEnd::Due,
                () = context.clock.stopping() => InlineBackoffEnd::DomainStopping,
            }
        };
        await_until_emitter_stop_deadline(control.stop_rx, backoff)
            .await
            .map_err(|()| emitter_stop_deadline_elapsed())
    }
}

impl OpenEmitterConnector {
    fn pending_acks(&self, buffer: &EmitterBatchBuffer) -> EmitterAcknowledgements {
        EmitterAcknowledgements {
            runtime: buffer.pending_acks(),
            connector: self.connector.lifecycle().pending_acks(),
        }
    }

    /// One commit attempt of what the connector staged, once its commit is due or `reason` forces
    /// it.
    async fn commit_staged_once(
        &mut self,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        reason: EmitterCommitReason,
    ) -> EmitterRuntimeResult<Option<PublishReport>> {
        let Some(staged) = self.connector.lifecycle().staged_commit() else {
            self.commit_cadence.clear();
            return Ok(None);
        };
        if !reason.forces_commit() && !self.commit_is_due(context, staged)? {
            return Ok(None);
        }
        let attempt = context.interactions.begin(EmitterAttemptOperation::Commit);
        let acks = self.pending_acks(buffer);
        let committed = {
            let mut in_flight = context.interactions.work();
            in_flight.set(
                crate::metrics::EmitterWorkKind::InFlight,
                self.connector.lifecycle().staged_messages(),
            );
            let _confirmation_wait =
                EmitterConfirmationWaitGuard::begin(&context.confirmation_waits);
            let commit = Box::pin(self.connector.lifecycle_mut().commit());
            await_until_emitter_stop_deadline(
                control.stop_rx,
                context.remote_ack_timing.keep_alive_while(&acks, commit),
            )
            .await
            .map_err(|()| emitter_stop_deadline_elapsed())?
        };
        buffer.report_staged_messages(self.connector.lifecycle().staged_messages());
        let committed = committed.map_err(emitter_publish_failure);
        if let Err(error) = &committed {
            context.record_confirmation_timeout(error);
        }
        let outcome = match &committed {
            Ok(_) => EmitterAttemptOutcome::Succeeded,
            Err(error) => error.current_context().attempt_outcome(),
        };
        attempt.finish(outcome);
        // A commit the destination failed starts the staged rows' give-up clock; one the node's own
        // bounded execution refused judged nothing about the destination.
        if let Err(error) = &committed
            && error.current_context().is_retryable_publish_failure()
            && error.current_context().fails_the_destination()
        {
            control.give_up.record_commit_failure(error);
            if self.staged_give_up == GiveUpClock::NotStarted
                && let Some(clock) = control.give_up.started_clock()
            {
                self.staged_give_up = clock;
            }
        }
        let committed = committed?;
        // The commit published everything staged, so the next rows staged start a cadence and a
        // give-up clock of their own.
        self.commit_cadence.clear();
        self.staged_give_up = GiveUpClock::NotStarted;
        let report = committed.map(|report| {
            PublishReport::flushed(report.messages, report.bytes, report.domain_timestamp)
        });
        Ok(report)
    }

    /// Drops what the connector staged once the emitter has retried committing it for as long as
    /// its `GIVE UP AFTER` allows, and hands the acknowledgements the connector retained to `give_up`.
    /// Answers whether it gave the staged rows up.
    async fn give_up_staged_if_due(
        &mut self,
        give_up: &mut EmitterGiveUp,
        buffer: &mut EmitterBatchBuffer,
    ) -> bool {
        if !self.staged_give_up.has_run_out() {
            return false;
        }
        let staged = self.connector.lifecycle().staged_messages();
        let acks = self.connector.lifecycle_mut().abandon_staged().await;
        buffer.report_staged_messages(self.connector.lifecycle().staged_messages());
        give_up.collect_staged(acks, staged);
        self.commit_cadence.clear();
        self.staged_give_up = GiveUpClock::NotStarted;
        true
    }

    /// Whether the commit of what the connector staged is due: at once when it reached its size
    /// boundary, and otherwise once its cadence has passed since the first check that found it
    /// staged.
    ///
    /// The cadence is armed here rather than by the write that staged the rows: this check follows
    /// every write the emitter's own cadence releases, and a retry or a drain forces its commit
    /// without asking, so neither of them reads the domain clock.
    fn commit_is_due(
        &mut self,
        context: &EmitterConnectorContext,
        staged: EmitterStagedCommit,
    ) -> EmitterRuntimeResult<bool> {
        match staged {
            EmitterStagedCommit::SizeReached => Ok(true),
            EmitterStagedCommit::Cadence(interval) => {
                let snapshot = context.execution_snapshot()?;
                self.commit_cadence
                    .arm_logical(&context.clock, &snapshot, interval);
                self.commit_cadence
                    .is_due(&context.clock, &snapshot)
                    .change_context(EmitterRuntimeError::FlushTiming)
            }
        }
    }
}

pub(super) fn emitter_unavailable_reason(
    connector: &EmitterConnectorState,
    fault_injection: &ConfiguredFaultInjection,
    emitter: &EmitterName,
) -> Option<String> {
    if let Some(reason) = connector.unavailable_reason() {
        return Some(reason.to_owned());
    }
    if fault_injection.emitter_should_stall(emitter) {
        Some("fault injector stalled emitter publish".to_string())
    } else {
        None
    }
}

pub(super) async fn wait_for_emitter_work_cancel(work_cancel_rx: &mut watch::Receiver<bool>) {
    loop {
        nervix_primitives::task::consume_budget().await;
        if *work_cancel_rx.borrow() {
            return;
        }
        if work_cancel_rx.changed().await.is_err() {
            return;
        }
    }
}

impl EmitterConnectorContext {
    /// One write's outcome as it reaches the emitter.
    ///
    /// A test build can stall the emitter after it resolved the first records of a write: the
    /// answers for every later record are lost, as they are from a broker that stops answering
    /// after it accepted them, and the write fails as one whose outcome the emitter never
    /// learned, naming `connector`, the one that wrote. Any other build receives the outcome
    /// exactly as the emitter reported it.
    pub(super) fn received_outcome<Id: Copy + Ord>(
        &self,
        connector: ConnectorKind,
        records: usize,
        outcome: PerRecordOutcome<Id>,
    ) -> PerRecordOutcome<Id> {
        if records == 0 {
            return outcome;
        }
        let Some(resolved) = self
            .runtime
            .inner
            .fault_injection
            .take_emitter_connector_stall(&self.emitter)
        else {
            return outcome;
        };
        stalled_after_resolving(outcome.into_parts(), resolved, connector)
    }

    /// A row request emitter's `outcome` for a write of `records` requests, as
    /// [`Self::received_outcome`] receives a record emitter's.
    pub(super) fn received_row_request_outcome(
        &self,
        connector: ConnectorKind,
        records: usize,
        outcome: RowRequestOutcome,
    ) -> RowRequestOutcome {
        if records == 0 {
            return outcome;
        }
        let Some(resolved) = self
            .runtime
            .inner
            .fault_injection
            .take_emitter_connector_stall(&self.emitter)
        else {
            return outcome;
        };
        stalled_row_requests_after_resolving(outcome, resolved, connector)
    }

    /// A row write emitter's `outcome` for an attempt of `writes` writes, as
    /// [`Self::received_outcome`] receives a record emitter's.
    pub(super) fn received_row_write_outcome(
        &self,
        connector: ConnectorKind,
        writes: usize,
        outcome: RowWriteOutcome,
    ) -> RowWriteOutcome {
        if writes == 0 {
            return outcome;
        }
        let Some(resolved) = self
            .runtime
            .inner
            .fault_injection
            .take_emitter_connector_stall(&self.emitter)
        else {
            return outcome;
        };
        stalled_row_writes_after_resolving(outcome, resolved, connector)
    }
}

/// One answer an emitter gave for one record of a write.
enum EmitterAnswer<Id> {
    Delivered(Id),
    Rejected(RejectedEmitterMember<Id>),
}

impl<Id: Copy> EmitterAnswer<Id> {
    fn id(&self) -> Id {
        match self {
            Self::Delivered(id) => *id,
            Self::Rejected(rejected) => rejected.id,
        }
    }
}

/// The answers of an outcome as they arrive from an emitter of `connector` that stalled after it
/// resolved `resolved` records: the answers for every record after the first `resolved`, in the
/// order the host handed them over, never arrive, and the write fails as one whose outcome is
/// unknown. The stall replaces whatever failure the emitter reported, records it said a broken
/// transfer wrote included, so those stay unresolved like every other record the stall left
/// unanswered.
fn stalled_after_resolving<Id: Copy + Ord>(
    parts: PerRecordOutcomeParts<Id>,
    resolved: usize,
    connector: ConnectorKind,
) -> PerRecordOutcome<Id> {
    let mut answers = Vec::with_capacity(
        parts
            .delivered
            .len()
            .checked_add(parts.rejected.len())
            .assured("both counts total answers this node already holds in memory"),
    );
    for id in parts.delivered {
        answers.push(EmitterAnswer::Delivered(id));
    }
    for rejected in parts.rejected {
        answers.push(EmitterAnswer::Rejected(rejected));
    }
    answers.sort_by_key(EmitterAnswer::id);
    let mut stalled = PerRecordOutcome::with_capacity(resolved);
    for answer in answers.into_iter().take(resolved) {
        match answer {
            EmitterAnswer::Delivered(id) => stalled.deliver(id),
            EmitterAnswer::Rejected(rejected) => stalled.reject(rejected),
        }
    }
    stalled.fail(injected_stall(resolved, connector));
    stalled
}

/// The failure of a write whose emitter of `connector` the fault injector stalled after it resolved
/// `resolved` records.
fn injected_stall(resolved: usize, connector: ConnectorKind) -> Report<EmitterWriteError> {
    Report::new(EmitterWriteError::Publish {
        connector: connector.keyword(),
    })
    .attach_printable(format!(
        "fault injector stalled the emitter after it resolved {resolved} records"
    ))
}

/// A row request emitter's `outcome` as it arrives from an emitter of `connector` that stalled after
/// it resolved `resolved` requests, as [`stalled_after_resolving`] cuts a record emitter's. A
/// division answers for the request it divides, after every request before it, so it arrives only
/// when the stall came after it.
fn stalled_row_requests_after_resolving(
    outcome: RowRequestOutcome,
    resolved: usize,
    connector: ConnectorKind,
) -> RowRequestOutcome {
    let RowRequestOutcomeParts { answers, end } = outcome.into_parts();
    let answers = answers.into_parts();
    let answered = answers
        .delivered
        .len()
        .checked_add(answers.rejected.len())
        .assured("both counts total answers this node already holds in memory");
    let mut stalled =
        RowRequestOutcome::from(stalled_after_resolving(answers, resolved, connector));
    if let Some(end) = end
        && answered < resolved
    {
        match end {
            RowRequestWriteEnd::Divide(division) => stalled.divide(division),
            RowRequestWriteEnd::Unavailable(request) => stalled.unavailable(*request),
        }
    }
    stalled
}

/// A row write emitter's `outcome` as it arrives from an emitter of `connector` that stalled after it
/// answered for `resolved` writes, as [`stalled_after_resolving`] cuts a record emitter's.
fn stalled_row_writes_after_resolving(
    outcome: RowWriteOutcome,
    resolved: usize,
    connector: ConnectorKind,
) -> RowWriteOutcome {
    let RowWriteOutcomeParts { mut answers, .. } = outcome.into_parts();
    answers.sort_by_key(|answered| answered.id);
    let mut stalled = RowWriteOutcome::with_capacity(resolved);
    for AnsweredRowWrite { id, answer } in answers.into_iter().take(resolved) {
        stalled.answer(id, answer);
    }
    stalled.fail(injected_stall(resolved, connector));
    stalled
}

/// A connector's publish failure as this emitter's own. A destination that refuses the write as
/// it is configured is retried like an outage, on the same policy, and shown as misconfigured while
/// it lasts: nothing is wrong with the rows, so none of them fails before `GIVE UP AFTER` passes.
pub(super) fn emitter_publish_failure(
    error: Report<EmitterWriteError>,
) -> Report<EmitterRuntimeError> {
    if let ConnectorOutcome::Misconfiguration = error.current_context().outcome() {
        error.change_context(EmitterRuntimeError::DestinationMisconfigured)
    } else {
        error.change_context(EmitterRuntimeError::PublishBatch)
    }
}

impl EmitterRuntimeError {
    /// The host's existing decision projected into the bounded observation label.
    fn attempt_outcome(&self) -> EmitterAttemptOutcome {
        if *self == Self::InvalidConnectorConfig || self.is_misconfiguration() {
            return EmitterAttemptOutcome::Misconfigured;
        }
        if self.is_retryable_publish_failure()
            || matches!(self, Self::StopDeadlineElapsed | Self::ShutdownWhileStalled)
        {
            return EmitterAttemptOutcome::Transient;
        }
        EmitterAttemptOutcome::Violation
    }
}

pub(super) async fn finish_rejected_records(
    context: &EmitterConnectorContext,
    batches: &mut [EmitterPublishBatch],
    rejected: Vec<RejectedEmitterRecord>,
    operation: MessageErrorOperation,
) -> EmitterRuntimeResult<()> {
    let mut outcomes = context.interactions.record_outcomes();
    for rejected in rejected {
        nervix_primitives::task::consume_budget().await;
        let position = rejected.position;
        let class = rejected.class();
        let execution_now = row_execution_time(batches, position)?;
        let error = rejected.into_error(execution_now, operation);
        let newly_rejected = route_row_error(context, batches, position, error).await?;
        if newly_rejected {
            outcomes.reject(class);
        }
    }
    Ok(())
}

/// The execution time of the batch the row at `position` came from, which the message error a row
/// is given carries as its time.
pub(super) fn row_execution_time(
    batches: &[EmitterPublishBatch],
    position: EmitterRecordPosition,
) -> EmitterRuntimeResult<Timestamp> {
    let batch = batches.get(position.batch_index).ok_or_else(|| {
        Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
            "record rejection references missing emitter batch {}",
            position.batch_index
        ))
    })?;
    Ok(batch.execution_now())
}

/// Hands `error` to the emitter's error arms for the row at `position`, and resolves the row once
/// the arms have handled it, however they end. Answers whether this resolved the row: a row an
/// earlier answer resolved stays as it was. Once the domain's teardown keeps the emitter's failures
/// from its arms, the row is refused to its source and counted among what the teardown cuts.
pub(super) async fn route_row_error(
    context: &EmitterConnectorContext,
    batches: &mut [EmitterPublishBatch],
    position: EmitterRecordPosition,
    error: RaisedMessageError,
) -> EmitterRuntimeResult<bool> {
    let EmitterRecordPosition {
        batch_index,
        row_index,
    } = position;
    let batch = batches.get_mut(batch_index).ok_or_else(|| {
        Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
            "record rejection references missing emitter batch {batch_index}"
        ))
    })?;
    let execution_now = batch.execution_now();
    let RejectedRecordInput {
        record,
        partial_output,
        materialized_state,
    } = batch.rejected_record_input(row_index)?;
    let key = batch
        .relay_batch()
        .keys
        .get(row_index)
        .cloned()
        .ok_or_else(|| {
            Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                "record rejection row {row_index} has no branch key"
            ))
        })?;
    let acks = batch
        .relay_batch()
        .acks
        .copy_row(row_index)
        .ok_or_else(|| {
            Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                "record rejection row {row_index} has no acknowledgment set"
            ))
        })?;
    if context.cut_report.keeps_failures() {
        let refusal = error.message;
        let newly_rejected = batch
            .mark_rejected_after_delivery(row_index, std::future::ready(()))
            .await?;
        if newly_rejected {
            acks.no_ack(refusal);
            context.cut_report.count_kept_failures(1);
        }
        return Ok(newly_rejected);
    }
    batch
        .mark_rejected_after_delivery(
            row_index,
            std::pin::pin!(async {
                // The arms resolve the row however they end, so every outcome rejects it here.
                context
                    .runtime
                    .handle_structured_message_error(MessageErrorHandling {
                        executor: &context.executor,
                        routing: Some(&context.routing.load()),
                        domain: &context.domain,
                        node_kind: ModelKind::Emitter,
                        node: &ModelName::from(&context.emitter),
                        arms: Some(ErrorArmsSite::Node),
                        message: RelayMessage { key, record, acks },
                        error,
                        partial_output,
                        materialized_state,
                        ingest_metadata: None,
                        execution_now,
                    })
                    .await;
            }),
        )
        .await
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::{EmitterRecordId, ParsedRetryPolicy, RowRequestDivision};
    use nervix_connector_fake::{FakeEmitter, PublishAnswer, PublishScript, Rows};

    mod interaction_metrics;
    mod stopping;

    use super::*;
    use crate::runtime::test_fixtures::{
        emitter_context, input_batch, input_batch_with, input_value, test_domain_clock_authority,
        unpaced_domain_state,
    };

    #[test]
    fn a_misconfigured_open_retries_from_backoff_and_grows_to_maximum() {
        let unavailable = EmitterConnectorState::Unavailable {
            reason: "refused setup".to_owned(),
            external_code: None,
            retry_open: Some(EmitterRetryKind::Misconfigured),
        };
        let mut backoff = RuntimeReconnectBackoff::from_policy(
            ParsedRetryPolicy {
                backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(40),
            },
            nervix_connector::RetryBackoffSettings::default(),
        );

        for expected in [10, 20, 40, 40] {
            assert_eq!(
                unavailable.installation_retry_delay(&mut backoff),
                Duration::from_millis(expected)
            );
        }
        backoff.reset();
        assert_eq!(
            unavailable.installation_retry_delay(&mut backoff),
            Duration::from_millis(10)
        );
    }

    #[nervix_primitives::test]
    async fn queued_stop_bounds_an_active_infrastructure_retry() {
        let (commands, mut command_rx) = mpsc::channel(1);
        let (stop_signal, mut stop_rx) = watch::channel(None);
        let task_stop_signal = stop_signal.clone();
        let retry_started = Arc::new(Notify::new());
        let task_retry_started = retry_started.clone();
        let task = nervix_primitives::task::spawn(async move {
            let mut backoff = RuntimeReconnectBackoff::from_policy(
                ParsedRetryPolicy {
                    backoff: Duration::from_secs(30),
                    max_backoff: Duration::from_secs(30),
                },
                nervix_connector::RetryBackoffSettings::default(),
            );
            let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
            let (acks, _completion) = AckSet::root();
            let timing = SharedRemoteAckTiming::default();
            task_retry_started.notify_one();
            let retry = backoff.wait_with_ack_alive(&timing, &mut shutdown_rx, &acks);
            assert!(
                await_until_emitter_stop_deadline(&mut stop_rx, retry)
                    .await
                    .is_err(),
                "the queued stop deadline must interrupt the active retry wait"
            );

            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("the stop command must remain queued while retrying");
            };
            task_stop_signal.send_replace(None);
            let _ = response.send(Err(Report::new(EmitterRuntimeError::StopDeadlineElapsed)
                .attach_printable("infrastructure retry exceeded drain deadline")));
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: super::emitter_supervision::emitter_discard_channel().0,
        };
        retry_started.notified().await;

        let started = Instant::now();
        let failed = scheduled
            .stop(
                Duration::from_millis(40),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("the active infrastructure retry must fail the bounded drain");
        assert_eq!(
            failed.drain_description().as_deref(),
            Some("infrastructure retry exceeded drain deadline")
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a 30 second retry backoff must not hide a 40 millisecond drain deadline"
        );
        let (_, retained) = failed.into_parts();
        assert!(
            retained.stop_signal.borrow().is_none(),
            "a recoverable stop failure must clear its stop signal"
        );
    }

    /// Exercise a real codec-initialization failure before the fake transport can be reached.
    fn unencodable_emitter() -> super::super::emitter_encoding::EncodedRecordEmitter {
        let schema = crate::runtime::test_fixtures::EntrypointTestDomain {
            relays: &[],
            fields: &[("another_field", ParseAsType::I64)],
            branch_fields: &[],
        };
        super::super::emitter_encoding::EncodedRecordEmitter {
            connector: Box::new(nervix_connector_fake::FakeEmitter::<
                nervix_connector_fake::Records,
            >::new([])),
            codec: schema.codec(),
            batch: None,
        }
    }

    fn mapped_emitter(
        publisher: FakeEmitter<Rows>,
    ) -> super::super::emitter_values::MappedRowEmitter {
        let emitter = crate::runtime::test_fixtures::named("staging");
        let values = [nervix_models::EmitterValueMapping {
            column: "value".to_string(),
            expression: crate::runtime::test_fixtures::expression("input.value"),
        }];
        let mapping = crate::emitter_start_plan::MappedValuesPlan::decide(
            &emitter,
            &crate::emitter_start_plan::EmitterPlanLabel::new(
                nervix_models::ConnectorKind::ClickHouse,
            ),
            &values,
            None,
        )
        .assured("the fixture maps its integer input unchanged");
        let projection = super::super::emitter_values::MappedValuesProjection::compile(
            super::super::emitter_values::MappedValuesProjectionInit {
                vm_settings: nervix_vm::VmSettings::default(),
                emitter: &emitter,
                mapping: &mapping,
                input_schema: crate::runtime::test_fixtures::input_schema().arrow_schema(),
                input_sensitivity: crate::runtime::test_fixtures::input_schema().vm_sensitivity(),
                udfs: None,
            },
        )
        .assured("the fixture's input field is available to the mapping");
        super::super::emitter_values::MappedRowEmitter::new(Box::new(publisher), projection)
    }

    /// Use the production mapped-row adapter for the fixture's staged connector.
    fn staging_emitter(
        cadence: Duration,
        size_boundary: u64,
        commit_failure: Option<EmitterWriteError>,
    ) -> super::super::emitter_values::MappedRowEmitter {
        let mut publisher = FakeEmitter::new(PublishScript::Repeat(PublishAnswer::ConfirmAll))
            .staging(cadence, size_boundary);
        if let Some(error) = commit_failure {
            publisher.commit_errors.push_back(Report::new(error));
        }
        mapped_emitter(publisher)
    }

    /// A buffer that releases every batch the moment it takes it, so the write that stages a batch
    /// follows its acceptance at once.
    fn releasing_buffer() -> EmitterBatchBuffer {
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(60),
            max_batch_size: 1,
        });
        buffer
    }

    /// Hands `batch` to the emitter through its publish path and returns what that published.
    async fn publish(
        connector: &mut EmitterConnectorState,
        context: &EmitterConnectorContext,
        control: &mut EmitterPublishControl<'_>,
        buffer: &mut EmitterBatchBuffer,
        batch: EmitterPublishBatch,
    ) -> Option<PublishReport> {
        match connector
            .publish_batch(context, control, buffer, batch)
            .await
        {
            Ok(published) => published,
            Err(failure) => panic!(
                "the staging write must succeed: {}",
                emitter_error_message(failure.error())
            ),
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_force_flush_retry_keeps_its_records_while_the_next_policy_is_published() {
        use super::super::emitter_task::pending_emitter_flush_policy;

        let context = emitter_context();
        let mut events = context.runtime.events().subscribe();
        let initial = FlushPolicy::Each {
            interval: "1h".into(),
            max_batch_size: "1MiB".into(),
        };
        let next = FlushPolicy::Each {
            interval: "1h".into(),
            max_batch_size: "1B".into(),
        };
        let (flush_policy, mut updates) = watch::channel(initial.clone());
        let mut buffer = EmitterBatchBuffer::default();
        buffer
            .reconfigure(&context, &initial)
            .expect("the clock is installed");
        let batch = |value| {
            EmitterPublishBatch::from_batch(
                input_batch_with(value, 0, AckSet::empty()),
                Timestamp::from_unix_nanos(1),
            )
        };
        assert!(!buffer.push(&context, batch(1)).expect("the first row fits"));

        let mut connector =
            EmitterConnectorState::opened(Box::new(mapped_emitter(FakeEmitter::new([
                PublishAnswer::Fail,
                PublishAnswer::ConfirmAll,
            ]))));
        let fault_injection = ConfiguredFaultInjection::default();
        let (_shutdown, mut shutdown_rx) = watch::channel(false);
        let (_stop, mut stop_rx) = watch::channel(None);
        let mut backoff = RuntimeReconnectBackoff::default();
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        {
            let mut flush = std::pin::pin!(connector.flush_all(
                "scripted",
                &context,
                &mut control,
                &mut buffer,
                EmitterPublishAttemptKind::Initial,
            ));
            nervix_primitives::select! {
                _ = flush.as_mut() => panic!("the first attempt leaves the force flush retrying"),
                event = events.recv() => {
                    let RuntimeEvent::Error(error) = event.expect("the refusal is reported");
                    assert!(error.message.contains("failed to flush"));
                }
            }
            ScheduledEmitterTask::publish_flush_policy(&flush_policy, next.clone())
                .expect("the running emitter accepts a policy during the retry");
            let report = flush
                .await
                .expect("the retry succeeded")
                .expect("one row was sent");
            assert_eq!(report.messages, 1);
        }

        assert!(buffer.is_empty(), "the force flush settled the row once");
        let policy = pending_emitter_flush_policy(&mut updates).expect("the new policy is visible");
        assert_eq!(policy, next);
        buffer
            .reconfigure(&context, &policy)
            .expect("the clock is installed");
        assert!(
            buffer
                .push(&context, batch(2))
                .expect("the next row uses the new size bound")
        );
    }

    #[nervix_primitives::test]
    async fn staged_rows_wait_one_commit_cadence_from_the_write_that_staged_them() {
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let context = emitter_context();
        let cadence = Duration::from_millis(20);
        let mut connector =
            EmitterConnectorState::opened(Box::new(staging_emitter(cadence, u64::MAX, None)));
        let mut buffer = releasing_buffer();

        let before = context
            .execution_snapshot()
            .expect("the fixture clock is installed")
            .now();
        // The batch was accepted at a domain time far older than the write that stages it, which
        // must not shorten the cadence its staged rows wait.
        let published = publish(
            &mut connector,
            &context,
            &mut control,
            &mut buffer,
            EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
        )
        .await;
        let after = context
            .execution_snapshot()
            .expect("the fixture clock is installed")
            .now();

        assert!(
            published.is_none(),
            "a staged row is sent only by its commit"
        );
        assert_eq!(connector.staged_messages(), 1);
        let due_at = connector
            .commit_cadence_due_at()
            .expect("the check after the staging write arms the commit cadence");
        let earliest = before
            .checked_add(cadence)
            .expect("the fixture clock reads a recent domain time");
        let latest = after
            .checked_add(cadence)
            .expect("the fixture clock reads a recent domain time");
        assert!(
            earliest <= due_at && due_at <= latest,
            "the commit cadence must start when the rows are staged: due at {due_at:?}, staged \
             between {before:?} and {after:?}"
        );

        connector
            .cadence_wake(&context.clock, &buffer)
            .wait()
            .await
            .expect("the fixture clock reaches the commit cadence");
        let committed = connector
            .flush_due("staging", &context, &mut control, &mut buffer, false)
            .await
            .expect("the commit due on its cadence succeeds");

        assert_eq!(committed.map(|report| report.messages), Some(1));
        assert_eq!(connector.staged_messages(), 0);
        assert!(
            connector.commit_cadence_due_at().is_none(),
            "the rows staged next start a commit cadence of their own"
        );
    }

    #[nervix_primitives::test]
    async fn rows_staged_up_to_the_size_boundary_commit_with_the_write_that_staged_them() {
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let context = emitter_context();
        let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
            Duration::from_secs(60),
            1,
            None,
        )));
        let mut buffer = releasing_buffer();

        let published = publish(
            &mut connector,
            &context,
            &mut control,
            &mut buffer,
            EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
        )
        .await;

        assert_eq!(published.map(|report| report.messages), Some(1));
        assert_eq!(connector.staged_messages(), 0);
        assert!(
            connector.commit_cadence_due_at().is_none(),
            "a commit due at the size boundary arms no cadence"
        );
    }

    #[nervix_primitives::test]
    async fn a_drain_commits_staged_rows_without_reading_the_domain_clock() {
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let mut context = emitter_context();
        let domain = unpaced_domain_state(context.domain.as_str());
        let lifecycle = DomainClockLifecycle::new(context.domain.clone());
        lifecycle.synchronize(&domain, &test_domain_clock_authority());
        context.clock = lifecycle
            .bind()
            .expect("the fixture installs an unpaced domain clock");
        let mut connector = EmitterConnectorState::opened(Box::new(staging_emitter(
            Duration::from_secs(60),
            u64::MAX,
            None,
        )));
        let mut buffer = releasing_buffer();
        let published = publish(
            &mut connector,
            &context,
            &mut control,
            &mut buffer,
            EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
        )
        .await;
        assert!(published.is_none());
        assert!(connector.commit_cadence_due_at().is_some());

        // Stopping a domain stops its clock before its emitters drain.
        lifecycle.stop(domain.start_version);
        assert!(
            context.execution_snapshot().is_err(),
            "a stopped domain has no domain time to read"
        );
        let drained = connector
            .flush_all(
                "staging",
                &context,
                &mut control,
                &mut buffer,
                EmitterPublishAttemptKind::Initial,
            )
            .await
            .expect("a drain commits what is staged without the domain clock");

        assert_eq!(drained.map(|report| report.messages), Some(1));
        assert_eq!(connector.staged_messages(), 0);
        assert!(connector.commit_cadence_due_at().is_none());
    }

    #[test]
    fn a_stalled_emitter_keeps_only_its_first_answers_in_the_order_they_were_handed_over() {
        let mut outcome = PerRecordOutcome::with_capacity(3);
        outcome.deliver(EmitterRecordId::new(2));
        outcome.reject(RejectedEmitterMember::external(
            EmitterRecordId::new(1),
            Timestamp::from_unix_nanos(1),
            "refused".to_string(),
            None,
        ));
        outcome.deliver(EmitterRecordId::new(0));

        let stalled =
            stalled_after_resolving(outcome.into_parts(), 2, ConnectorKind::Kafka).into_parts();

        assert_eq!(stalled.delivered, vec![EmitterRecordId::new(0)]);
        assert_eq!(
            stalled
                .rejected
                .iter()
                .map(|rejected| rejected.id)
                .collect::<Vec<_>>(),
            vec![EmitterRecordId::new(1)]
        );
        let error = emitter_publish_failure(
            stalled
                .infrastructure_error
                .expect("a stalled emitter leaves the write unresolved"),
        );
        assert!(emitter_publish_error_is_retryable(&error));
        assert_eq!(
            emitter_error_message(&error),
            "fault injector stalled the emitter after it resolved 2 records"
        );
        // The failure names the connector that wrote, as every publish failure does.
        assert_eq!(
            error.downcast_ref::<EmitterWriteError>(),
            Some(&EmitterWriteError::Publish { connector: "KAFKA" })
        );
    }

    #[test]
    fn a_stalled_row_request_emitter_keeps_a_division_only_when_it_resolved_it() {
        for (resolved, delivered, divided) in [
            (1, vec![EmitterRecordId::new(0)], false),
            (
                2,
                vec![EmitterRecordId::new(0), EmitterRecordId::new(1)],
                false,
            ),
            (
                3,
                vec![EmitterRecordId::new(0), EmitterRecordId::new(1)],
                true,
            ),
        ] {
            let mut outcome = RowRequestOutcome::with_capacity(2);
            outcome.deliver(EmitterRecordId::new(1));
            outcome.deliver(EmitterRecordId::new(0));
            outcome.divide(RowRequestDivision {
                id: EmitterRecordId::new(2),
                parts: Vec::new(),
            });

            let RowRequestOutcomeParts { answers, end } =
                stalled_row_requests_after_resolving(outcome, resolved, ConnectorKind::Otel)
                    .into_parts();

            let answers = answers.into_parts();
            assert_eq!(answers.delivered, delivered, "stalled after {resolved}");
            assert_eq!(
                end.map(|end| match end {
                    RowRequestWriteEnd::Divide(division) => division.id,
                    RowRequestWriteEnd::Unavailable(request) => request.id,
                }),
                divided.then_some(EmitterRecordId::new(2)),
                "stalled after {resolved}"
            );
            assert!(
                answers.infrastructure_error.is_some(),
                "a stalled emitter leaves the write unresolved"
            );
        }
    }

    #[cfg(feature = "testing")]
    #[test]
    fn an_armed_stall_cuts_the_next_row_request_write_that_hands_over_requests() {
        /// A write that delivered request 0 and divided request 1.
        fn divided_write() -> RowRequestOutcome {
            let mut outcome = RowRequestOutcome::with_capacity(1);
            outcome.deliver(EmitterRecordId::new(0));
            outcome.divide(RowRequestDivision {
                id: EmitterRecordId::new(1),
                parts: Vec::new(),
            });
            outcome
        }

        let context = emitter_context();
        context
            .runtime
            .inner
            .fault_injection
            .stall_emitter_connector_after_resolving("output", 1);

        let empty = context
            .received_row_request_outcome(ConnectorKind::Otel, 0, divided_write())
            .into_parts();
        assert!(
            empty.end.is_some(),
            "a write that handed over no request arrives as the emitter reported it"
        );

        let stalled = context
            .received_row_request_outcome(ConnectorKind::Otel, 2, divided_write())
            .into_parts();
        assert!(
            stalled.end.is_none(),
            "the emitter stalled before it divided request 1"
        );
        let answers = stalled.answers.into_parts();
        assert_eq!(answers.delivered, vec![EmitterRecordId::new(0)]);
        assert!(
            answers.infrastructure_error.is_some(),
            "a stalled emitter leaves the write unresolved"
        );

        let after = context
            .received_row_request_outcome(ConnectorKind::Otel, 2, divided_write())
            .into_parts();
        assert!(after.end.is_some(), "the stall cut one write");
        assert!(after.answers.into_parts().infrastructure_error.is_none());
    }

    #[test]
    fn an_empty_write_never_consumes_an_armed_stall() {
        let context = emitter_context();
        let mut outcome = PerRecordOutcome::<EmitterRecordId>::with_capacity(0);
        outcome.deliver(EmitterRecordId::new(0));

        let received = context
            .received_outcome(ConnectorKind::Kafka, 0, outcome)
            .into_parts();

        assert_eq!(received.delivered, vec![EmitterRecordId::new(0)]);
        assert!(received.infrastructure_error.is_none());
    }

    #[nervix_primitives::test]
    async fn retry_wake_attempts_a_buffer_before_its_ordinary_deadline() {
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let context = emitter_context();
        let mut connector = EmitterConnectorState::opened(Box::new(unencodable_emitter()));
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(60),
            max_batch_size: u64::MAX,
        });
        buffer
            .push(
                &context,
                EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
            )
            .expect("retry batch must buffer");

        assert!(
            connector
                .flush_due("nats", &context, &mut control, &mut buffer, false)
                .await
                .expect("ordinary wake must remain idle")
                .is_none()
        );
        let error = match connector
            .flush_due("nats", &context, &mut control, &mut buffer, true)
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("retry wake must attempt the buffered batch"),
        };

        assert_eq!(*error.current_context(), EmitterRuntimeError::EncodeBatch);
        assert_eq!(buffer.pending().len(), 1);
    }

    #[test]
    fn a_started_commit_keeps_forcing_itself_through_every_retry() {
        assert!(!EmitterCommitReason::Cadence.forces_commit());
        assert!(EmitterCommitReason::Retry.forces_commit());
        assert!(EmitterCommitReason::Drain.forces_commit());

        assert_eq!(
            EmitterCommitReason::Cadence.forced(),
            EmitterCommitReason::Retry
        );
        assert_eq!(
            EmitterCommitReason::Retry.forced(),
            EmitterCommitReason::Retry
        );
        assert_eq!(
            EmitterCommitReason::Drain.forced(),
            EmitterCommitReason::Drain
        );
    }

    #[nervix_primitives::test]
    async fn flush_all_returns_the_failure_and_retains_unpublished_batches() {
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let context = emitter_context();
        let mut connector = EmitterConnectorState::opened(Box::new(unencodable_emitter()));
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
            minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        });
        buffer
            .push(
                &emitter_context(),
                EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
            )
            .expect("batch must buffer");

        let error = match connector
            .flush_all(
                "nats",
                &context,
                &mut control,
                &mut buffer,
                EmitterPublishAttemptKind::Initial,
            )
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("an unencodable buffered batch must fail final flush"),
        };

        assert_eq!(*error.current_context(), EmitterRuntimeError::EncodeBatch);
        assert_eq!(buffer.pending().len(), 1);
        assert_eq!(buffer.pending()[0].message_count(), 1);
    }

    #[test]
    fn publish_failure_drains_exactly_the_batches_owned_by_the_buffer() {
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(60),
            max_batch_size: u64::MAX,
        });
        let context = emitter_context();
        buffer
            .push(
                &context,
                EmitterPublishBatch::from_batch(
                    input_batch_with(1, 0, AckSet::empty()),
                    Timestamp::from_unix_nanos(100),
                ),
            )
            .expect("older batch must buffer");
        buffer
            .push(
                &context,
                EmitterPublishBatch::from_batch(
                    input_batch_with(2, 0, AckSet::empty()),
                    Timestamp::from_unix_nanos(100),
                ),
            )
            .expect("current clone must buffer");
        let mut current = Some(EmitterPublishBatch::from_batch(
            input_batch_with(2, 0, AckSet::empty()),
            Timestamp::from_unix_nanos(100),
        ));
        let failure = EmitterPublishFailure::buffer(Report::new(EmitterRuntimeError::EncodeBatch));

        let (error, failed) = failure.drain_failed_batches(&mut current, &mut buffer);

        assert_eq!(*error.current_context(), EmitterRuntimeError::EncodeBatch);
        assert!(current.is_none());
        assert!(buffer.is_empty());
        assert_eq!(
            failed.len(),
            2,
            "the current caller clone must not be duplicated"
        );
        assert_eq!(input_value(failed[0].relay_batch()), 1);
        assert_eq!(input_value(failed[1].relay_batch()), 2);
    }

    #[test]
    fn caller_owned_publish_failure_includes_current_after_older_buffered_batches() {
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
            minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        });
        buffer
            .push(
                &emitter_context(),
                EmitterPublishBatch::from_batch(
                    input_batch_with(1, 0, AckSet::empty()),
                    Timestamp::from_unix_nanos(100),
                ),
            )
            .expect("older batch must buffer");
        let mut current = Some(EmitterPublishBatch::from_batch(
            input_batch_with(2, 0, AckSet::empty()),
            Timestamp::from_unix_nanos(100),
        ));
        let failure = EmitterPublishFailure::caller(Report::new(
            EmitterRuntimeError::FlushPolicyNotInitialized,
        ));

        let (_error, failed) = failure.drain_failed_batches(&mut current, &mut buffer);

        assert!(current.is_none());
        assert!(buffer.is_empty());
        assert_eq!(failed.len(), 2);
        assert_eq!(input_value(failed[0].relay_batch()), 1);
        assert_eq!(input_value(failed[1].relay_batch()), 2);
    }

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn buffering_does_not_wait_for_emitter_fault_until_a_flush_is_required() {
        let fault_injection = ConfiguredFaultInjection::default();
        fault_injection.fail_emitter("output");
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let context = emitter_context();
        let mut connector = EmitterConnectorState::Unavailable {
            retry_open: None,
            reason: "test emitter intentionally has no client".to_string(),
            external_code: None,
        };
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(60),
            max_batch_size: u64::MAX,
        });

        let published = match connector
            .publish_batch(
                &context,
                &mut control,
                &mut buffer,
                EmitterPublishBatch::from_batch(input_batch(), Timestamp::from_unix_nanos(100)),
            )
            .await
        {
            Ok(published) => published,
            Err(failure) => panic!(
                "a batch below the flush boundary must only be buffered: {}",
                emitter_error_message(failure.error())
            ),
        };

        assert!(published.is_none());
        assert_eq!(buffer.pending().len(), 1);
        assert_eq!(buffer.pending()[0].message_count(), 1);
    }
}
