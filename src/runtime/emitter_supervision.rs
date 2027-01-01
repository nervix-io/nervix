//! Emitter task commands, supervision and startup against its typed execution plan.
//!
//! Layer: data plane.
//! - **Owns.** The task's stop command, publication of its flush policy, lifecycle guards, and
//!   node-local plan binding before a task starts.
//! - **Depends on.** Typed emitter plans, relay fan-in, resolved resource mounts, and runtime
//!   services.
//! - **Must not know.** Semantic emitter or client Models, connector-specific emitter construction,
//!   or placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "emitter supervision replaces and retires concrete emitter task lifetimes"
    )
)]

use error_stack::ResultExt as _;
use nervix_connector::physical_time::PhysicalDeadline;

use super::*;
use crate::{
    emitter_execution_plan::{EmitterInputPlan, EmitterInputUnits},
    runtime_drain_count::DrainCount,
};

pub(super) type EmitterReconfigureResult<T> = Result<T, Report<EmitterReconfigureError>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum EmitterReconfigureError {
    #[error("scheduled emitter task is unavailable for reconfiguration")]
    Unavailable,
}

/// What an emitter is retrying: the publish path itself, the commit that publishes what its
/// emitter staged, or writes its destination refuses as it is configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmitterRetryKind {
    Infrastructure,
    Commit,
    /// The destination refuses the writes as it is configured; an operator's repair ends it.
    Misconfigured,
}

impl EmitterRetryKind {
    /// The kind of retry a failed publish attempt waits on.
    pub(super) fn publish(error: &Report<EmitterRuntimeError>) -> Self {
        if error.current_context().is_misconfiguration() {
            Self::Misconfigured
        } else {
            Self::Infrastructure
        }
    }

    /// The kind of retry a failed commit of staged rows waits on.
    pub(super) fn commit(error: &Report<EmitterRuntimeError>) -> Self {
        if error.current_context().is_misconfiguration() {
            Self::Misconfigured
        } else {
            Self::Commit
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EmitterRetryStatus {
    pub(super) kind: EmitterRetryKind,
    pub(super) reconnect: RuntimeReconnectStatus,
    /// When the emitter gives up the oldest unit it is retrying, absent while no unit's
    /// `GIVE UP AFTER` clock runs.
    pub(super) give_up_at: Option<PhysicalDeadline>,
}

pub(super) struct EmitterConfirmationWaitGuard {
    /// The emitter's publishes awaiting confirmation, which wakes a drain registered with it when
    /// one ends.
    pub(super) active_waits: Arc<DrainCount>,
}

impl EmitterConfirmationWaitGuard {
    pub(super) fn begin(active_waits: &Arc<DrainCount>) -> Self {
        active_waits.add(1);
        Self {
            active_waits: active_waits.clone(),
        }
    }
}

impl Drop for EmitterConfirmationWaitGuard {
    fn drop(&mut self) {
        self.active_waits.subtract(1);
    }
}

pub(super) enum EmitterTaskCommand {
    Stop {
        deadline: Instant,
        response: oneshot::Sender<emitter_task::EmitterRuntimeResult<()>>,
    },
    /// Replaces the emitter's resolved start plan in place after a mount-only client rebind,
    /// preserving buffered batches, row states and source acknowledgements.
    ReloadClient {
        plan: Box<EmitterStartPlan>,
        response: oneshot::Sender<emitter_task::EmitterRuntimeResult<()>>,
    },
}

impl RelayInteractionCommand for EmitterTaskCommand {
    fn drain_inputs_before_handling(&self) -> bool {
        matches!(self, Self::Stop { .. })
    }

    fn cancels_external_waits_while_draining(&self) -> bool {
        matches!(self, Self::Stop { .. })
    }
}

#[derive(Debug)]
pub(super) struct ScheduledEmitterTask {
    /// A client that stopped itself has no transport to drain. Its task still owns cleanup.
    pub(super) client_stop: nervix_connector::ClientReceiveStop,
    /// How a teardown that reports its cuts learns what this task still held at its end.
    pub(super) cut_report: Arc<emitter_task::cut_report::EmitterCutReport>,
    pub(super) commands: mpsc::Sender<EmitterTaskCommand>,
    /// The latest flush policy of this instance. The buffer's owner observes changes at its
    /// collection boundary, including when a command arrives during a publish.
    pub(super) flush_policy: watch::Sender<FlushPolicy>,
    /// The deadline of the stop this task is performing, which bounds its attempts and the finish
    /// of its emitter. A stop command publishes it, and so does a stopping domain execution before its
    /// teardown ends the task.
    pub(super) stop_signal: watch::Sender<Option<Instant>>,
    pub(super) task: JoinHandle<()>,
    /// How a drop destroys the task at once.
    pub(super) discard: EmitterDiscardHandle,
}

/// The side of a scheduled emitter task a drop holds: the signal that ends the task's loop
/// wherever it is, and the answer of what the task released as done.
#[derive(Debug)]
pub(super) struct EmitterDiscardHandle {
    signal: CancellationToken,
    released: oneshot::Receiver<entity_drop::DiscardedWorkCounts>,
}

/// The side of a scheduled emitter task its loop holds.
pub(super) struct EmitterDiscardSignal {
    signal: CancellationToken,
    released: oneshot::Sender<entity_drop::DiscardedWorkCounts>,
}

/// A discard handle and the signal its task's loop ends at.
pub(super) fn emitter_discard_channel() -> (EmitterDiscardHandle, EmitterDiscardSignal) {
    let signal = CancellationToken::new();
    let (sender, receiver) = oneshot::channel();
    (
        EmitterDiscardHandle {
            signal: signal.clone(),
            released: receiver,
        },
        EmitterDiscardSignal {
            signal,
            released: sender,
        },
    )
}

impl EmitterDiscardSignal {
    /// The signal itself, which every wait of the emitter's task ends at.
    pub(super) fn cancellation(&self) -> CancellationToken {
        self.signal.clone()
    }

    /// Answers the drop with what the emitter released as done.
    pub(super) fn answer(self, released: entity_drop::DiscardedWorkCounts) {
        self.released
            .send(released)
            .means_peer_left("emitter drop requester");
    }
}

/// Why a scheduled emitter task did not stop. A drain the task itself failed keeps the task's own
/// report beneath [`ScheduledEmitterStopError::Drain`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(super) enum ScheduledEmitterStopError {
    #[error("scheduled emitter task is unavailable for stopping")]
    Unavailable,
    #[error("scheduled emitter task timed out accepting its stop command")]
    AcceptTimeout,
    #[error("scheduled emitter task dropped its stop response")]
    ResponseDropped,
    #[error("scheduled emitter task failed to drain")]
    Drain,
}

/// A stop that failed, together with the task it leaves running, which a later stop can still end.
#[derive(Debug)]
pub(super) struct ScheduledEmitterStopFailure {
    error: Report<ScheduledEmitterStopError>,
    task: ScheduledEmitterTask,
}

/// Every way starting an emitter on this node fails, from binding its plan to the node's relays,
/// codecs and clients to compiling the programs its task runs. Each step reports its own variant
/// beneath [`EmitterStartError::Start`], which names the emitter and its domain.
#[derive(Debug, Error)]
pub(crate) enum EmitterStartError {
    #[error("failed to start emitter '{emitter}' in domain '{domain}'")]
    Start {
        domain: DomainName,
        emitter: EmitterName,
    },
    #[error("the emitter has no input relay")]
    NoInputRelay,
    #[error("input relay '{relay}' has no schema on this node")]
    MissingInputSchema { relay: RelayName },
    #[error("input relay '{relay}' has no resolved parametrization on this node")]
    MissingInputParametrization { relay: RelayName },
    #[error("failed to resolve client '{client}'")]
    ResolveClient { client: ClientName },
    #[error("codec '{codec}' is not instantiated on this node")]
    MissingCodec { codec: CodecName },
    #[error("cannot publish batches through codec '{codec}'")]
    BatchCodec { codec: CodecName },
    #[error("the route program did not compile")]
    Route,
    #[error("the ordering group did not compile")]
    OrderingGroup,
    #[error("the envelope did not compile")]
    Envelope,
    #[error("the FROM WHERE of input relay '{relay}' did not compile")]
    SourceFilter { relay: RelayName },
    #[error("the input collection policy is invalid")]
    CollectPolicy,
}

pub(super) fn clear_emitter_stop_signal(
    stop_signal: &watch::Sender<Option<Instant>>,
    deadline: Instant,
) {
    stop_signal.send_if_modified(|pending| {
        if *pending == Some(deadline) {
            *pending = None;
            true
        } else {
            false
        }
    });
}

impl ScheduledEmitterStopFailure {
    fn new(error: Report<ScheduledEmitterStopError>, task: ScheduledEmitterTask) -> Self {
        Self { error, task }
    }

    /// The task's own description of a drain it failed, which the stop report holds as a printable
    /// attachment that a rendered chain does not show; absent when the stop failed before the
    /// task answered, or the task described nothing.
    pub(super) fn drain_description(&self) -> Option<String> {
        emitter_task::emitter_attached_message(&self.error)
    }

    /// The report of why the stop failed, and the task it leaves running.
    pub(super) fn into_parts(self) -> (Report<ScheduledEmitterStopError>, ScheduledEmitterTask) {
        (self.error, self.task)
    }
}

impl ScheduledEmitterTask {
    /// Destroys the emitter at once, as the drop that removes it does: the task's loop ends
    /// wherever it is, a publish on the wire included, every record the emitter holds is released
    /// as done, and its transport client closes without finishing. Answers what was released once
    /// the task has ended, which it is waited for as `wait` asks. A task that ended before the drop
    /// answers nothing.
    pub(super) async fn discard(
        self,
        wait: TaskStopWait,
    ) -> Option<entity_drop::DiscardedWorkCounts> {
        let Self {
            commands,
            flush_policy,
            stop_signal,
            mut task,
            discard,
            client_stop: _,
            cut_report: _,
        } = self;
        let EmitterDiscardHandle { signal, released } = discard;
        signal.cancel();
        let ended = wait
            .wait(&mut task, |waited| {
                warn!(
                    waited = %humantime::format_duration(waited),
                    "dropped emitter task is still ending; waiting for it"
                );
            })
            .await;
        match ended {
            TaskStopOutcome::Finished(_) => {}
            TaskStopOutcome::Enforced => {
                task.abort();
                (&mut task).join_after_shutdown("dropped emitter").await;
            }
            TaskStopOutcome::LimitPassed => {
                warn!(
                    "dropped emitter task was still ending when the limit of its stop passed; \
                     ending it"
                );
                task.abort();
                (&mut task).join_after_shutdown("dropped emitter").await;
            }
        }
        // The loop has ended, so its remaining control handles can close together, and the task
        // has either answered what it released or never will.
        drop(commands);
        drop(flush_policy);
        drop(stop_signal);
        released.await.ok()
    }

    /// Gives the task the deadline by which it finishes its emitter once terminal teardown ends it.
    /// The stopping domain execution calls this before it signals the shutdown, so the task already
    /// holds the deadline when the shutdown ends its loop.
    pub(super) fn finish_by(&self, deadline: Instant) {
        self.stop_signal.send_replace(Some(deadline));
    }

    /// Installs the next flush policy. Its publication is independent of the destination and of
    /// any data work the emitter has underway.
    pub(super) fn publish_flush_policy(
        target: &watch::Sender<FlushPolicy>,
        policy: FlushPolicy,
    ) -> EmitterReconfigureResult<()> {
        target
            .send(policy)
            .map_err(|_| Report::new(EmitterReconfigureError::Unavailable))
    }

    /// Sends a resolved client-mount replacement to a running emitter task and waits until the
    /// task has either adopted the new connector generation or deferred it behind an unsettled
    /// ambiguous delivery.
    pub(super) async fn reload_client(
        commands: &mpsc::Sender<EmitterTaskCommand>,
        client_stop: &nervix_connector::ClientReceiveStop,
        plan: EmitterStartPlan,
    ) -> EmitterReconfigureResult<()> {
        if client_stop.failure().is_some() {
            return Ok(());
        }
        let (response, receiver) = oneshot::channel();
        let command = EmitterTaskCommand::ReloadClient {
            plan: Box::new(plan),
            response,
        };
        if commands.send(command).await.is_err() {
            if client_stop.failure().is_some() {
                return Ok(());
            }
            return Err(Report::new(EmitterReconfigureError::Unavailable));
        }
        match receiver.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) if client_stop.failure().is_some() => Ok(()),
            Ok(Err(_)) | Err(_) => Err(Report::new(EmitterReconfigureError::Unavailable)),
        }
    }

    /// Stops the emitter as a planned operation does: it drains what it holds and finishes its
    /// client by `drain_timeout` from now, the operation's own deadline, and the task is waited for
    /// as `wait` asks, with no limit of its own. The emitter answers once its drain and its finish,
    /// which that deadline bounds, have ended.
    pub(super) async fn stop(
        mut self,
        drain_timeout: Duration,
        wait: TaskStopWait,
    ) -> Result<(), ScheduledEmitterStopFailure> {
        if self.client_stop.failure().is_some() {
            self.join_stopped(wait).await;
            return Ok(());
        }
        let (response, receiver) = oneshot::channel();
        let deadline = Instant::now() + drain_timeout;
        let command = EmitterTaskCommand::Stop { deadline, response };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, self.commands.send(command))
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) if self.client_stop.failure().is_some() => {
                self.join_stopped(wait).await;
                return Ok(());
            }
            Ok(Err(_)) => {
                return Err(ScheduledEmitterStopFailure::new(
                    Report::new(ScheduledEmitterStopError::Unavailable),
                    self,
                ));
            }
            Err(_) => {
                return Err(ScheduledEmitterStopFailure::new(
                    Report::new(ScheduledEmitterStopError::AcceptTimeout),
                    self,
                ));
            }
        }
        self.stop_signal.send_replace(Some(deadline));
        let answered = wait
            .wait(receiver, |waited| {
                warn!(
                    waited = %humantime::format_duration(waited),
                    "scheduled emitter is still draining for its stop; waiting for it"
                );
            })
            .await;
        let response = match answered {
            TaskStopOutcome::Finished(Ok(response)) => response,
            TaskStopOutcome::Finished(Err(_)) if self.client_stop.failure().is_some() => {
                self.join_stopped(wait).await;
                return Ok(());
            }
            TaskStopOutcome::Finished(Err(_)) => {
                clear_emitter_stop_signal(&self.stop_signal, deadline);
                return Err(ScheduledEmitterStopFailure::new(
                    Report::new(ScheduledEmitterStopError::ResponseDropped),
                    self,
                ));
            }
            // An enforced stop ends the task at once, with what it holds.
            TaskStopOutcome::Enforced => {
                self.task.abort();
                self.task.join_after_shutdown("scheduled emitter").await;
                return Ok(());
            }
            TaskStopOutcome::LimitPassed => {
                warn!(
                    "scheduled emitter was still draining for its stop when the limit of its stop \
                     passed; ending it"
                );
                self.task.abort();
                self.task.join_after_shutdown("scheduled emitter").await;
                return Ok(());
            }
        };
        if let Err(error) = response {
            clear_emitter_stop_signal(&self.stop_signal, deadline);
            return Err(ScheduledEmitterStopFailure::new(
                error.change_context(ScheduledEmitterStopError::Drain),
                self,
            ));
        }
        self.join_stopped(wait).await;
        Ok(())
    }

    async fn join_stopped(&mut self, wait: TaskStopWait) {
        let ended = wait
            .wait(&mut self.task, |waited| {
                warn!(
                    waited = %humantime::format_duration(waited),
                    "scheduled emitter is still ending after its drain; waiting for it"
                );
            })
            .await;
        match ended {
            TaskStopOutcome::Finished(Ok(())) => {}
            TaskStopOutcome::Finished(Err(error)) => {
                // The task either answered a planned stop or reported its terminal client fault.
                // Both paths have already ended publication, so a failed join is logged here.
                warn!(error = %error, "scheduled emitter task join failed after it stopped");
            }
            TaskStopOutcome::Enforced => {
                self.task.abort();
                (&mut self.task)
                    .join_after_shutdown("scheduled emitter")
                    .await;
            }
            TaskStopOutcome::LimitPassed => {
                warn!(
                    "scheduled emitter was still ending after its drain when the limit of its \
                     stop passed; ending it"
                );
                self.task.abort();
                (&mut self.task)
                    .join_after_shutdown("scheduled emitter")
                    .await;
            }
        }
    }
}

impl Runtime {
    pub(in crate::runtime) fn emitter_task_deps(
        &self,
        deps: ExecutionBuildDeps<'_>,
        emitter: &EmitterExecutionPlan,
    ) -> error_stack::Result<EmitterTaskDeps, EmitterStartError> {
        let failure = |error: EmitterStartError| {
            Report::new(error).change_context(EmitterStartError::Start {
                domain: deps.domain.clone(),
                emitter: emitter.name.clone(),
            })
        };
        let Some(input_relay) = emitter.inputs.first().map(|input| &input.relay) else {
            return Err(failure(EmitterStartError::NoInputRelay));
        };
        let Some(input_schema) = deps.relay_schemas.get(input_relay).cloned() else {
            return Err(failure(EmitterStartError::MissingInputSchema {
                relay: input_relay.clone(),
            }));
        };
        let Some(input_parametrization) = deps.relay_parametrizations.get(input_relay).cloned()
        else {
            return Err(failure(EmitterStartError::MissingInputParametrization {
                relay: input_relay.clone(),
            }));
        };
        Ok(EmitterTaskDeps {
            input_schema,
            input_parametrization,
            materialized_relay_specs: deps.materialized_relay_specs.clone(),
            lookups: deps.lookups.clone(),
        })
    }

    pub(super) fn emitter_status(
        &self,
        key: &DomainNodeUnitRef,
    ) -> Arc<task_status::TaskStatus<EmitterRetryStatus>> {
        if let Some(status) = self.inner.emitter_statuses.get(key) {
            return status.clone();
        }
        // Execution preparation serializes this entity's first registration before instances start.
        let status = Arc::new(task_status::TaskStatus::<EmitterRetryStatus>::default());
        self.inner
            .emitter_statuses
            .insert(key.clone(), status.clone());
        status
    }

    pub(super) fn register_emitter_readiness(&self, key: &DomainNodeUnitRef) -> Arc<AtomicBool> {
        let ready = Arc::new(AtomicBool::new(false));
        self.inner
            .emitter_readiness
            .insert(key.clone(), ready.clone());
        ready
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_emitter_transient_error_with_backoff(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
        error: impl Into<String>,
        backoff: Duration,
    ) {
        self.record_emitter_retry_with_backoff(
            domain,
            emitter,
            error,
            backoff,
            EmitterRetryKind::Infrastructure,
        );
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_commit_failure_with_backoff(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
        error: impl Into<String>,
        backoff: Duration,
    ) {
        self.record_emitter_retry_with_backoff(
            domain,
            emitter,
            error,
            backoff,
            EmitterRetryKind::Commit,
        );
    }

    #[cfg(test)]
    pub(super) fn record_emitter_retry_with_backoff(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
        error: impl Into<String>,
        backoff: Duration,
        kind: EmitterRetryKind,
    ) {
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Emitter,
            emitter.clone(),
        ));
        self.emitter_status(&key).fail(
            error.into(),
            Some(EmitterRetryStatus {
                kind,
                reconnect: RuntimeReconnectStatus {
                    backoff,
                    retry_at: Instant::now() + backoff,
                },
                give_up_at: None,
            }),
        );
    }

    pub(super) fn emitter_confirmation_counter(&self, key: &DomainNodeUnitRef) -> Arc<DrainCount> {
        self.inner
            .emitter_confirmation_waits
            .entry(key.clone())
            .or_default()
            .clone()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn begin_emitter_confirmation_wait(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
    ) -> EmitterConfirmationWaitGuard {
        let key = DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Emitter,
            emitter.clone(),
        ));
        EmitterConfirmationWaitGuard::begin(&self.emitter_confirmation_counter(&key))
    }

    /// Resolves the mounts in an already decided emitter plan for `unit`.
    pub(in crate::runtime) fn resolve_emitter_start_plan(
        &self,
        domain: &DomainName,
        emitter: &EmitterExecutionPlan,
        unit: Unit,
    ) -> error_stack::Result<EmitterStartPlan, EmitterStartError> {
        let start = EmitterStartError::Start {
            domain: domain.clone(),
            emitter: emitter.name.clone(),
        };
        // A client whose templates name the instance that connects renders this unit's index:
        // the instance index of an emitter with instances, and 0 for one that runs a single unit,
        // as CREATE CLIENT validated it.
        let connector = emitter.connector.connector.kind().connector();
        emitter
            .connector
            .clone()
            .resolve_clients(|client| {
                let config = &client.config;
                self.resolve_connector_client_config(
                    domain,
                    connector,
                    config.mount.as_ref(),
                    &config.entries,
                    instance_index(unit),
                )
                .change_context_lazy(|| EmitterStartError::ResolveClient {
                    client: client.name.clone(),
                })
            })
            .change_context(start)
    }

    /// Resolves the mounts in an already decided emitter plan, then starts the task of its `unit`.
    pub(in crate::runtime) fn spawn_emitter_task(
        &self,
        build: EmitterTaskBuildDeps<'_>,
        emitter: EmitterExecutionPlan,
        unit: Unit,
        inputs: Vec<EmitterInput>,
    ) -> error_stack::Result<ScheduledEmitterTask, EmitterStartError> {
        let domain = build.domain;
        let start = EmitterStartError::Start {
            domain: domain.clone(),
            emitter: emitter.name.clone(),
        };
        let plan = self.resolve_emitter_start_plan(domain, &emitter, unit)?;
        emitter_task::EmitterTask::spawn(self, build, emitter, plan, unit, inputs)
            .change_context(start)
    }
}

/// The index a unit's client configuration templates render: an instance's index, and 0 for the
/// one unit an emitter without instances runs.
fn instance_index(unit: Unit) -> u64 {
    match unit.kind() {
        nervix_models::UnitKind::Instance(index) => index,
        nervix_models::UnitKind::Single | nervix_models::UnitKind::Partition(_) => 0,
    }
}

/// One relay consumer an emitter unit reads: the whole relay, or one relay unit it serves beside
/// its other units of the same relay.
pub(in crate::runtime) struct EmitterInput {
    pub(in crate::runtime) relay: RelayName,
    pub(in crate::runtime) relay_unit: Option<Unit>,
    pub(in crate::runtime) fan_in: RelayRuntimeFanIn,
}

impl EmitterInput {
    /// What `unit` of `emitter`, the graph node `reader`, reads from the relay of `input`. Each
    /// input attaches to the registration the reader has there, or makes it.
    pub(in crate::runtime) fn of_relay(
        reader: &NodeRef,
        emitter: &EmitterExecutionPlan,
        unit: Unit,
        input: &EmitterInputPlan,
        fanout: &RelayBoundaryFanout,
    ) -> Vec<Self> {
        let relay_units = match emitter.input_units(unit, input) {
            EmitterInputUnits::WholeRelay => {
                return vec![Self {
                    relay: input.relay.clone(),
                    relay_unit: None,
                    fan_in: fanout.register_reader(reader, emitter.mode),
                }];
            }
            EmitterInputUnits::Units(relay_units) => relay_units,
        };
        let mut inputs = Vec::with_capacity(relay_units.len());
        for relay_unit in relay_units {
            inputs.push(Self {
                relay: input.relay.clone(),
                relay_unit: Some(relay_unit),
                fan_in: fanout.register_unit_reader(reader, emitter.mode, relay_unit),
            });
        }
        inputs
    }
}

/// Registration ends with its emitter task. A replacement task owns different retained handles.
pub(super) struct EmitterTaskRegistration {
    runtime: Runtime,
    key: DomainNodeUnitRef,
    status: Arc<task_status::TaskStatus<EmitterRetryStatus>>,
    confirmations: Arc<DrainCount>,
    readiness: Arc<AtomicBool>,
}

impl EmitterTaskRegistration {
    pub(super) fn new(context: &EmitterConnectorContext) -> Self {
        // The task registered its status and confirmation counts before this registration; a
        // drain registered with the domain's emitters registers with them now.
        context.runtime.inner.emitter_registrations.notify_waiters();
        Self {
            runtime: context.runtime.clone(),
            key: context.registry_key(),
            status: context.status.clone(),
            confirmations: context.confirmation_waits.clone(),
            readiness: context.readiness.clone(),
        }
    }
}

impl Drop for EmitterTaskRegistration {
    fn drop(&mut self) {
        self.runtime
            .inner
            .emitter_readiness
            .remove_if(&self.key, |_, current| {
                Arc::ptr_eq(current, &self.readiness)
            });
        self.runtime
            .inner
            .emitter_statuses
            .remove_if(&self.key, |_, current| Arc::ptr_eq(current, &self.status));
        self.runtime
            .inner
            .emitter_confirmation_waits
            .remove_if(&self.key, |_, current| {
                Arc::ptr_eq(current, &self.confirmations)
            });
        self.runtime.inner.emitter_registrations.notify_waiters();
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    #[test]
    fn retiring_readiness_cannot_change_or_remove_its_replacement() {
        use super::*;
        let predecessor = crate::runtime::test_fixtures::emitter_context();
        let key = predecessor.registry_key();
        let registration = EmitterTaskRegistration::new(&predecessor);
        let replacement = predecessor.runtime.register_emitter_readiness(&key);
        predecessor.emitter_host().mark_ready();
        assert!(!replacement.load(Ordering::Relaxed));
        replacement.store(true, Ordering::Relaxed);
        predecessor.emitter_host().mark_unready();
        assert!(replacement.load(Ordering::Relaxed));
        drop(registration);
        assert!(
            predecessor
                .runtime
                .inner
                .emitter_readiness
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(&current, &replacement))
        );
    }

    use std::time::Duration;

    use nervix_models::{
        AckMode, CreateEmitter, CreateRelay, EmitterEntity, ProcessorInputs, RelayParametrization,
        RetryPolicy, ScheduledDomain, ZeroMqEmitter, ZeroMqPushEmitter,
    };
    use nervix_primitives::{
        sync::{atomic::AtomicBool, mpsc, oneshot, watch},
        time::Instant,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::emitter_execution_plan::EmitterExecutionPlans;

    /// The execution plan of one ZeroMQ emitter that reads relay `events` through a Syslog codec,
    /// as a domain's installed schedule decides it.
    fn zero_mq_emitter_plan() -> EmitterExecutionPlan {
        let emitter = CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: nervix_models::EmitterInstances::ONE,
            name: named("audit"),
            from: ProcessorInputs::new(vec![named("events")], Vec::new()),
            body: nervix_models::EmitterBody::Codec {
                codec: named("event_codec"),
            },
            envelope: Box::new(nervix_models::EmitterEnvelope::default()),
            connector: Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
                ZeroMqPushEmitter {
                    mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                        retry_policy: nervix_models::EmitterRetryPolicy {
                            pacing: RetryPolicy {
                                backoff: "250ms".to_string(),
                                max_backoff: "30s".to_string(),
                            },
                            give_up_after: None,
                            lost_in_flight: None,
                        },
                    },
                    client: named("emitter"),
                },
            ))),
            batch: None,
            flush_policy: FlushPolicy::Immediate,
            error_arms: nervix_models::ErrorArms::NONE,
            mode: AckMode::Attached,
            construction: nervix_models::RouteConstruction::default(),
            materialized_state: Vec::new(),
        };
        let schedule = ScheduledDomain::new(
            domain("edge"),
            vec![
                scheduled_model(nervix_models::Model::Schema(nervix_models::CreateSchema {
                    labels: Default::default(),
                    name: named("event"),
                    fields: vec![nervix_models::SchemaField {
                        name: named("seq"),
                        ty: nervix_models::ParseAsType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                })),
                scheduled_model(nervix_models::Model::Codec(nervix_models::CreateCodec {
                    labels: Default::default(),
                    name: named("event_codec"),
                    wire_format: nervix_models::CodecWireFormat::Syslog,
                    schema: named("event"),
                    encoding_rules: Vec::new(),
                })),
                scheduled_model(nervix_models::Model::ClientZeroMq(
                    nervix_models::CreateClientZeroMq {
                        labels: Default::default(),
                        name: named("emitter"),
                        mount: None,
                        config: Default::default(),
                    },
                )),
                scheduled_model(nervix_models::Model::Relay(CreateRelay {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("events"),
                    schema: named("event"),
                    buffer: nonzero!(2usize),
                    parametrization: RelayParametrization::unparametrized(),
                    materialized_state: None,
                })),
                scheduled_model(nervix_models::Model::Emitter(emitter)),
            ],
            Vec::new(),
        );
        let activation =
            DomainActivationPlan::from_scheduled_nodes(&domain("edge"), &schedule.schedule.nodes)
                .assured("the fixture schedule declares its schema, codec and relay");
        let plans = EmitterExecutionPlans::from_scheduled_nodes(
            &schedule.schedule.nodes,
            &schedule.placement,
            &activation,
        )
        .assured("the fixture emitter has its client, codec and input relay");
        plans
            .emitter(&named("audit"))
            .assured("the fixture schedule holds the emitter")
            .as_ref()
            .clone()
    }

    #[test]
    fn an_emitter_that_cannot_bind_its_input_names_itself_its_domain_and_the_relay() {
        let runtime = Runtime::default();
        let plan = zero_mq_emitter_plan();
        let relay_schemas = HashMap::default();
        let relay_parametrizations = HashMap::default();
        let materialized_relay_specs = HashMap::default();
        let lookups = HashMap::default();

        let error = runtime
            .emitter_task_deps(
                ExecutionBuildDeps {
                    vm_settings: nervix_vm::VmSettings::default(),
                    domain: &domain("edge"),
                    relay_schemas: &relay_schemas,
                    relay_parametrizations: &relay_parametrizations,
                    materialized_relay_specs: &materialized_relay_specs,
                    lookups: &lookups,
                    udfs: None,
                },
                &plan,
            )
            .err()
            .assured("an input relay this node has no schema for cannot start the emitter");

        assert!(matches!(
            error.downcast_ref::<EmitterStartError>(),
            Some(EmitterStartError::Start { emitter, .. }) if emitter.as_str() == "audit"
        ));
        let names_the_failed_step = error.frames().any(|frame| {
            matches!(
                frame.downcast_ref::<EmitterStartError>(),
                Some(EmitterStartError::MissingInputSchema { relay }) if relay.as_str() == "events"
            )
        });
        assert!(
            names_the_failed_step,
            "the failed step must stay beneath the start context: {error:#}"
        );
        assert_eq!(
            format!("{error:#}"),
            "failed to start emitter 'audit' in domain 'edge': input relay 'events' has no schema \
             on this node"
        );
    }

    #[nervix_primitives::test]
    async fn scheduled_emitter_stop_keeps_a_failed_drain_task_available_for_retry() {
        let drain_timeout = Duration::from_millis(50);
        let started = Instant::now();
        let (commands, mut command_rx) = mpsc::channel(2);
        let (stop_signal, _stop_rx) = watch::channel(None);
        let task = nervix_primitives::task::spawn(async move {
            let Some(EmitterTaskCommand::Stop { deadline, response }) = command_rx.recv().await
            else {
                panic!("expected the first emitter stop command");
            };
            // `stop` reads the clock before it sends, so its deadline cannot be later than the
            // drain timeout measured from the instant this receiver observed the command.
            // Anchoring the bound to an observation taken after the deadline was computed keeps
            // it exact under any scheduling delay, where a fixed tolerance would only hold on an
            // idle machine.
            let observed = Instant::now();
            assert!(deadline > started);
            assert!(deadline <= observed + drain_timeout);
            let _ = response.send(Err(Report::new(
                emitter_task::EmitterRuntimeError::FinalFlush,
            )
            .attach_printable("transport drain failed")));

            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("expected the retried emitter stop command");
            };
            let _ = response.send(Ok(()));
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: emitter_discard_channel().0,
        };

        let failed = scheduled
            .stop(
                drain_timeout,
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("a failed transport drain must fail the emitter stop");
        assert_eq!(
            failed.drain_description().as_deref(),
            Some("transport drain failed")
        );
        let (_, scheduled) = failed.into_parts();

        scheduled
            .stop(
                drain_timeout,
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect("the retained emitter task must accept a later successful stop");
    }

    #[nervix_primitives::test]
    async fn scheduled_emitter_stop_clears_signal_when_the_response_is_dropped() {
        let (commands, mut command_rx) = mpsc::channel(1);
        let (stop_signal, _stop_rx) = watch::channel(None);
        let task = nervix_primitives::task::spawn(async move {
            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("expected an emitter stop command");
            };
            drop(response);
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: emitter_discard_channel().0,
        };

        let failed = scheduled
            .stop(
                Duration::from_millis(50),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(50),
                },
            )
            .await
            .expect_err("a dropped drain response must retain the scheduled task");
        assert_eq!(failed.drain_description(), None);
        let (error, retained) = failed.into_parts();
        assert!(matches!(
            error.current_context(),
            ScheduledEmitterStopError::ResponseDropped
        ));
        assert!(
            retained.stop_signal.borrow().is_none(),
            "a dropped response must not leave the retained emitter interrupted"
        );
    }

    #[nervix_primitives::test]
    async fn scheduled_emitter_stop_returns_final_flush_failure_as_recoverable() {
        let (commands, mut command_rx) = mpsc::channel(1);
        let (stop_signal, _stop_rx) = watch::channel(None);
        let finished = Arc::new(AtomicBool::new(false));
        let task_finished = finished.clone();
        let task = nervix_primitives::task::spawn(async move {
            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("scheduled emitter must receive its stop command")
            };
            let _ = response.send(Err(Report::new(EmitterRuntimeError::FinalFlush)
                .attach_printable("emitter final flush failed: broker unavailable")));
            task_finished.store(true, Ordering::Release);
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: emitter_discard_channel().0,
        };

        let error = scheduled
            .stop(
                Duration::from_secs(1),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("final flush failure must reach the stopping caller");

        assert_eq!(
            error.drain_description().as_deref(),
            Some("emitter final flush failed: broker unavailable")
        );
        let (_, mut retained) = error.into_parts();
        let _ = (&mut retained.task).await;
        assert!(finished.load(Ordering::Acquire));
    }

    #[nervix_primitives::test]
    async fn scheduled_emitter_stop_retains_a_task_that_drops_its_response() {
        struct Dropped(Arc<AtomicBool>);

        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let (commands, mut command_rx) = mpsc::channel(1);
        let (stop_signal, _) = watch::channel(None);
        let dropped = Arc::new(AtomicBool::new(false));
        let task_dropped = dropped.clone();
        let task = nervix_primitives::task::spawn(async move {
            let _dropped = Dropped(task_dropped);
            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("scheduled emitter must receive its stop command")
            };
            drop(response);
            std::future::pending::<()>().await;
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: emitter_discard_channel().0,
        };

        let error = scheduled
            .stop(
                Duration::from_secs(1),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("a dropped response must fail stopping");

        assert_eq!(error.drain_description(), None);
        let (error, mut retained) = error.into_parts();
        assert!(matches!(
            error.current_context(),
            ScheduledEmitterStopError::ResponseDropped
        ));
        assert!(!dropped.load(Ordering::Acquire));
        retained.task.abort();
        let _ = (&mut retained.task).await;
        assert!(dropped.load(Ordering::Acquire));
    }

    /// A stop waits for the emitter's answer with no limit of its own: an emitter that answers long
    /// after its drain deadline is stopped, not abandoned.
    #[nervix_primitives::test(start_paused = true)]
    async fn scheduled_emitter_stop_waits_for_an_answer_long_after_its_deadline() {
        let (commands, mut command_rx) = mpsc::channel(1);
        let (stop_signal, _) = watch::channel(None);
        let task = nervix_primitives::task::spawn(async move {
            let Some(EmitterTaskCommand::Stop { response, .. }) = command_rx.recv().await else {
                panic!("scheduled emitter must receive its stop command")
            };
            nervix_primitives::time::sleep(Duration::from_secs(600)).await;
            response
                .send(Ok(()))
                .expect("the stop waits for the emitter's answer");
        });
        let scheduled = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task,
            discard: emitter_discard_channel().0,
        };
        let started = Instant::now();

        scheduled
            .stop(
                Duration::from_millis(5),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect("an emitter that answers late is stopped, not abandoned");

        assert!(started.elapsed() >= Duration::from_secs(600));
    }

    #[test]
    fn an_emitter_without_an_input_relay_or_its_parametrization_names_the_step_that_failed() {
        let runtime = Runtime::default();
        let edge = domain("edge");
        let relay_schemas = HashMap::from_iter([(
            named::<RelayName>("events"),
            test_schema(&[("value", ParseAsType::I64)]),
        )]);
        let relay_parametrizations = HashMap::default();
        let materialized_relay_specs = HashMap::default();
        let lookups = HashMap::default();
        let mut without_inputs = zero_mq_emitter_plan();
        without_inputs.inputs.clear();

        let no_input = runtime
            .emitter_task_deps(
                ExecutionBuildDeps {
                    vm_settings: nervix_vm::VmSettings::default(),
                    domain: &edge,
                    relay_schemas: &relay_schemas,
                    relay_parametrizations: &relay_parametrizations,
                    materialized_relay_specs: &materialized_relay_specs,
                    lookups: &lookups,
                    udfs: None,
                },
                &without_inputs,
            )
            .err()
            .assured("an emitter without an input relay cannot start");
        assert_eq!(
            format!("{no_input:#}"),
            "failed to start emitter 'audit' in domain 'edge': the emitter has no input relay"
        );

        let no_parametrization = runtime
            .emitter_task_deps(
                ExecutionBuildDeps {
                    vm_settings: nervix_vm::VmSettings::default(),
                    domain: &edge,
                    relay_schemas: &relay_schemas,
                    relay_parametrizations: &relay_parametrizations,
                    materialized_relay_specs: &materialized_relay_specs,
                    lookups: &lookups,
                    udfs: None,
                },
                &zero_mq_emitter_plan(),
            )
            .err()
            .assured("an input relay without resolved parametrization cannot start the emitter");
        assert_eq!(
            format!("{no_parametrization:#}"),
            "failed to start emitter 'audit' in domain 'edge': input relay 'events' has no \
             resolved parametrization on this node"
        );
    }

    #[nervix_primitives::test]
    async fn a_client_receive_failure_does_not_block_a_later_planned_stop() {
        let (commands, command_rx) = mpsc::channel(1);
        drop(command_rx);
        let (stop_signal, _) = watch::channel(None);
        let client_stop = nervix_connector::ClientReceiveStop::default();
        client_stop.stop(nervix_connector::ClientReceiveLimitExceeded::Frame {
            required: 2048,
            maximum: 1024,
        });
        let scheduled = ScheduledEmitterTask {
            client_stop,
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task: nervix_primitives::task::spawn(async {}),
            discard: emitter_discard_channel().0,
        };
        scheduled
            .stop(
                Duration::from_secs(1),
                TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .assured("an emitter that lost its client only needs to join its task");
    }

    #[nervix_primitives::test]
    async fn a_stop_its_task_cannot_take_retains_the_task_and_says_why() {
        let (commands, command_rx) = mpsc::channel(1);
        drop(command_rx);
        let (stop_signal, _) = watch::channel(None);
        let closed = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task: nervix_primitives::task::spawn(std::future::pending::<()>()),
            discard: emitter_discard_channel().0,
        };
        let unavailable = closed
            .stop(
                Duration::from_secs(1),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("a task whose commands closed cannot take its stop");
        let (error, retained) = unavailable.into_parts();
        assert!(matches!(
            error.current_context(),
            ScheduledEmitterStopError::Unavailable
        ));
        retained.task.abort();

        let (commands, _command_rx) = mpsc::channel(1);
        let (queued_response, _queued_receiver) = oneshot::channel();
        commands
            .send(EmitterTaskCommand::Stop {
                deadline: Instant::now(),
                response: queued_response,
            })
            .await
            .expect("the command queue holds one command");
        let (stop_signal, _) = watch::channel(None);
        let busy = ScheduledEmitterTask {
            client_stop: nervix_connector::ClientReceiveStop::default(),
            cut_report: Arc::default(),
            commands,
            flush_policy: watch::channel(FlushPolicy::Immediate).0,
            stop_signal,
            task: nervix_primitives::task::spawn(std::future::pending::<()>()),
            discard: emitter_discard_channel().0,
        };
        let unaccepted = busy
            .stop(
                Duration::from_millis(5),
                crate::runtime::TaskStopWait::Finish {
                    report_after: Duration::from_millis(5),
                },
            )
            .await
            .expect_err("a task whose command queue stays full cannot take its stop");
        let (error, retained) = unaccepted.into_parts();
        assert!(matches!(
            error.current_context(),
            ScheduledEmitterStopError::AcceptTimeout
        ));
        retained.task.abort();
    }
}
