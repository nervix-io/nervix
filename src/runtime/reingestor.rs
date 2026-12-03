//! Branch-boundary reingestor execution.
//!
//! Layer: data plane.
//! - **Owns.** Reingestor input evaluation, branch construction and route-local buffering.
//! - **Depends on.** Decision-layer reingestor plans, their bound programs, Arrow batches,
//!   materialized state and bound clocks.
//! - **Must not know.** Plexus parsing, placement selection or ingestor transport lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use indexmap::IndexMap;
use nervix_models::DiscardedWorkKind;

use super::{
    filter_map::{FilterMapSettlement, execute_filter_map_plan, settle_filter_map_plan},
    *,
};

/// Every way a reingestor fails to accept the input its relay interaction delivered. The
/// reingestor names itself when it reports the failure, and the acknowledgements of the input fail
/// with it.
#[derive(Debug, thiserror::Error)]
pub(super) enum ReingestorError {
    #[error("could not read the domain time of accepted input")]
    AcceptedInputClock,
}

/// Where the task of one reingestor input reads its relay's batches from.
pub(super) enum ReingestorInputConsumer {
    /// A consumer the relay boundary builder of a new execution registered for the input.
    Registered(RelayRuntimeFanIn),
    /// The services of a running relay, which register the input's consumer only once every input
    /// of the start is bound. A relay refuses attached delivery while a registered consumer has no
    /// receiver, so a start that fails must not register one.
    Deferred(Arc<RelayBoundaryServices>),
}

impl ReingestorInputConsumer {
    fn attach(self, mode: AckMode) -> RelayRuntimeFanIn {
        match self {
            Self::Registered(receiver) => receiver,
            Self::Deferred(services) => services.add_local_runtime_consumer(mode),
        }
    }
}

/// One reingestor input this node runs, before its programs are bound: the reingestor's plan, the
/// input relay, and where its task reads that relay's batches from.
pub(super) struct PlannedReingestorInput {
    pub(super) plan: Arc<ReingestorPlan>,
    pub(super) input: ReingestorInputPlan,
    pub(super) consumer: ReingestorInputConsumer,
}

/// The parametrized entrypoints and input tasks of the reingestors one build started.
#[derive(Default)]
pub(super) struct ReingestorRuntimes {
    pub(super) parametrized_entrypoints: HashMap<ModelName, Vec<Arc<IngestorRouteRuntime>>>,
    pub(super) tasks: HashMap<NodeRef, Vec<ReingestorTask>>,
}

/// The running task of one reingestor input and its own stop.
pub(super) struct ReingestorTask {
    /// Cancelled to stop this task while its domain keeps running. Its relay interaction then
    /// drains the input the task already received, a wait for required materialized state ends as
    /// a domain shutdown ends it, and the task flushes its output into its routes before it ends.
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl ReingestorTask {
    /// Stops this reingestor input and waits until its task has ended, with no limit of its own:
    /// the task drains the input it already received and flushes its output into its routes
    /// first.
    pub(super) async fn stop(self) {
        let Self { stop, task } = self;
        stop.cancel();
        task.join_after_shutdown("reingestor").await;
    }

    /// The task alone, for a stop that ends it through a signal of its own instead: a domain stop
    /// through the domain's shutdown signal, or a drop through the reingestor's discard signal.
    pub(super) fn into_task(self) -> JoinHandle<()> {
        self.task
    }

    /// A handle for `task`, which stands for a reingestor input's task in tests of what stops it.
    #[cfg(test)]
    pub(super) fn standing_for(task: JoinHandle<()>) -> Self {
        Self {
            stop: CancellationToken::new(),
            task,
        }
    }
}

/// How far a reingestor task took the work in its hands: as far as the work goes, or to a drop of
/// the reingestor, which ended the work where it waited once it had released as done what the
/// work still held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReingestorWorkEnd {
    Finished,
    Dropped,
}

/// Everything one batch of a reingestor input runs with: its domain's handles, the input's bound
/// programs and routes, how its wait for required materialized state ends, and where its routes
/// buffer what they build.
struct ReingestorBatchRun<'a> {
    handles: MaterializedDomainHandles<'a>,
    input: &'a BoundReingestorInput,
    wait: MaterializedBatchWaitContext<'a>,
    reingestor: &'a ReingestorName,
    mode: AckMode,
    general_error_policy: &'a GeneralErrorPolicy,
    parametrized_senders: &'a HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    remote_ack_timing: &'a SharedRemoteAckTiming,
    output_buffers: &'a mut ReingestorOutputBuffers,
}

/// What every route of a reingestor built from one batch, before the batch's shares are split
/// among them.
struct ReingestorRoutedBatch {
    output_relays: Vec<RelayName>,
    pending_batches: Vec<PendingProcessorOutputBatch>,
    pending_errors: Vec<ReingestorRouteError>,
    execution_now: Timestamp,
}

/// The error of one row a reingestor route rejected.
struct ReingestorRouteError {
    /// The index of the route that rejected the row.
    output_index: usize,
    error: PendingProcessorOutputMessageError,
}

/// How running a reingestor's routes over one batch ended.
enum ReingestorRouteEvaluation {
    Evaluated(ReingestorRoutedBatch),
    /// A failure resolved the batch's shares.
    Failed,
    /// A drop of the reingestor ended a route where it waited, with the batch still whole.
    Dropped,
}

/// The shares of one batch split among the route outputs and route errors that carry its rows.
struct ReingestorSplitBatch {
    /// The outputs of every route, in route order, each row holding its share.
    batches_by_output: Vec<Vec<RelayRecordBatch>>,
    /// For every row of the batch, the shares its route errors resolve, in the order of `errors`.
    error_shares: Vec<VecDeque<AckSet>>,
    errors: Vec<ReingestorRouteError>,
}

/// What one of a reingestor's input predicates left of a batch.
pub(super) enum ReingestorFilter {
    /// The messages that pass it, still holding their shares.
    Kept(RelayRecordBatch),
    /// No message passes it: each one it dropped, refused or failed was resolved.
    Settled,
    /// A drop of the reingestor ended the predicate where it waited, and what the batch still held
    /// was released as done.
    Dropped,
}

/// A reingestor task's side of the drop that destroys its reingestor.
///
/// The drop reaches the task as a value on the reingestor's discard signal. A forwarder turns that
/// value into `requested`, the token every wait of the task's work ends at: a wait for a worker or
/// for memory, for room in a route's entry point or in an error relay, or for required
/// materialized state. A wait the drop ends releases as done what the work still holds and counts
/// it in `released`, which the task answers once its work has stopped.
pub(super) struct ReingestorDrop {
    requested: CancellationToken,
    signal: watch::Receiver<Option<ReingestorDiscardAnswer>>,
    released: entity_drop::DiscardedWorkCounts,
    /// Cancels `requested` once the signal carries a drop, and ends with the task.
    _forwarder: AbortOnDropHandle<()>,
}

impl ReingestorDrop {
    /// The side of the drop `signal` carries that one reingestor task holds.
    fn watching(signal: watch::Receiver<Option<ReingestorDiscardAnswer>>) -> Self {
        let requested = CancellationToken::new();
        let forwarder = nervix_primitives::task::spawn({
            let requested = requested.clone();
            let mut signal = signal.clone();
            async move {
                // A signal that closes without carrying a drop asks for nothing.
                if signal.wait_for(Option::is_some).await.is_ok() {
                    requested.cancel();
                }
            }
        });
        Self {
            requested,
            signal,
            released: entity_drop::DiscardedWorkCounts::default(),
            _forwarder: AbortOnDropHandle::new(forwarder),
        }
    }

    /// The token every wait of the task's work ends at.
    pub(super) fn requested(&self) -> &CancellationToken {
        &self.requested
    }

    pub(super) fn is_requested(&self) -> bool {
        self.requested.is_cancelled()
    }

    /// Runs the work `start` makes to its end, unless the drop is requested first: then the work
    /// is dropped where it waits, and nothing is answered. Work that ends in the poll that sees the
    /// drop keeps its outcome, so a step that already took effect is never released again.
    pub(super) async fn cut<F: std::future::Future>(
        &self,
        start: impl FnOnce() -> F,
    ) -> Option<F::Output> {
        // The work is made where the cut keeps it, and the token's wait borrows it: handed to
        // `run_until_cancelled` by value, it would be kept twice, as that call's argument and
        // inside the future the call awaits.
        let mut work = std::pin::pin!(start());
        self.requested.run_until_cancelled(work.as_mut()).await
    }

    /// Releases every share of `batch` as done and counts its rows as unprocessed messages.
    pub(super) fn release_batch(&mut self, batch: RelayRecordBatch) {
        self.released
            .release_batch(DiscardedWorkKind::UnprocessedMessages, batch);
    }

    /// Releases `shares` as done, each the share of one message, and counts each message once.
    pub(super) fn release_shares<'a>(&mut self, shares: impl IntoIterator<Item = &'a AckSet>) {
        let mut messages: u64 = 0;
        for share in shares {
            share.ack_success();
            messages = messages
                .checked_add(1)
                .assured("the messages one reingestor holds on one node are fewer than u64::MAX");
        }
        self.count_released(messages);
    }

    /// Counts `messages` whose shares their own owner released as done.
    pub(super) fn count_released(&mut self, messages: u64) {
        self.released
            .add(DiscardedWorkKind::UnprocessedMessages, messages);
    }

    /// Releases as done the rows of `errors`, rejected rows whose errors no arm was offered yet.
    fn release_planned_errors(&mut self, errors: impl IntoIterator<Item = PlannedMessageError>) {
        for error in errors {
            self.release_shares([&error.message.acks]);
        }
    }

    /// Releases as done everything a task still holds once the drop ended its work: what its relay
    /// delivered that it has not taken, and every batch its routes buffered.
    fn release_held_work<C: RelayInteractionCommand>(
        &mut self,
        interaction: &mut RelayInteraction<C>,
        output_buffers: &mut ReingestorOutputBuffers,
    ) {
        interaction
            .release_held_input_as_done(DiscardedWorkKind::UnprocessedMessages, &mut self.released);
        for key in output_buffers.keys() {
            for batch in output_buffers.take(&key) {
                self.release_batch(batch);
            }
        }
    }

    /// Answers the drop with everything the task released as done.
    async fn answer(self) {
        // The forwarder cancels the token only once the signal carries the drop's answer channel.
        let answer = self
            .signal
            .borrow()
            .clone()
            .verified("the drop is requested only once its signal carries the answer channel");
        answer
            .send(self.released)
            .await
            .means_peer_left("reingestor drop requester");
    }
}

#[cfg(test)]
impl ReingestorDrop {
    /// A drop no one requests, for a test of work that must run to its end.
    pub(super) fn never_requested() -> Self {
        let (_signal, receiver) = watch::channel(None);
        Self::watching(receiver)
    }

    /// What the drop has released as done so far.
    pub(super) fn released(&self) -> &entity_drop::DiscardedWorkCounts {
        &self.released
    }
}

#[derive(Clone, Copy)]
pub(super) struct ReingestorDispatchContext<'a> {
    pub(super) routing: &'a DomainRoutingSnapshot,
    pub(super) domain: &'a DomainName,
    pub(super) reingestor: &'a ReingestorName,
    pub(super) mode: AckMode,
    pub(super) general_error_policy: &'a GeneralErrorPolicy,
    pub(super) parametrized_senders: &'a HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    pub(super) domain_clock: &'a DomainClock,
    pub(super) execution_now: Timestamp,
    /// The node's installed remote acknowledgement timing, kept from the reingestor task's start.
    /// Programs the reingestor runs over a batch report its acknowledgements alive by it.
    pub(super) remote_ack_timing: &'a SharedRemoteAckTiming,
}

impl<'a> ReingestorDispatchContext<'a> {
    fn output_flush(self) -> ReingestorOutputFlushContext<'a> {
        ReingestorOutputFlushContext {
            domain: self.domain,
            reingestor: self.reingestor,
            mode: self.mode,
            general_error_policy: self.general_error_policy,
            parametrized_senders: self.parametrized_senders,
            domain_clock: self.domain_clock,
        }
    }
}

#[derive(Clone, Copy)]
struct ReingestorOutputFlushContext<'a> {
    domain: &'a DomainName,
    reingestor: &'a ReingestorName,
    mode: AckMode,
    general_error_policy: &'a GeneralErrorPolicy,
    parametrized_senders: &'a HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    domain_clock: &'a DomainClock,
}

#[derive(Clone, Copy)]
pub(super) enum ReingestorOutputFlush {
    Due,
    All,
}

#[derive(Default)]
struct ReingestorBranchOutputBuffer {
    pending: Vec<RelayRecordBatch>,
    estimated_bytes: u64,
    flush_timer: BranchBufferTimer,
}

impl ReingestorBranchOutputBuffer {
    fn enqueue(
        &mut self,
        batch: RelayRecordBatch,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        self.flush_timer.arm_flush(policy, clock, snapshot)?;
        let deadline_reached = self.flush_timer.is_due(clock, snapshot)?;
        let estimated_bytes = self
            .estimated_bytes
            .checked_add(batch.estimated_bytes())
            .assured("both counts estimate batches this reingestor already holds in memory");
        self.pending.push(batch);
        self.estimated_bytes = estimated_bytes;
        Ok(deadline_reached || policy.size_boundary_reached(self.estimated_bytes))
    }
}

#[derive(Clone)]
struct ReingestorOutputBufferKey {
    output_index: usize,
    branch: Option<BranchKey>,
}

struct ReingestorOutputBuffers {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    routes: Vec<IndexMap<Option<BranchKey>, ReingestorBranchOutputBuffer>>,
    quiesce: OutputBufferQuiesceGauge,
}

impl ReingestorOutputBuffers {
    fn new(route_count: usize, quiesce_counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            routes: std::iter::repeat_with(IndexMap::new)
                .take(route_count)
                .collect(),
            quiesce: OutputBufferQuiesceGauge::new(quiesce_counters),
        }
    }

    fn enqueue(
        &mut self,
        output_index: usize,
        batch: RelayRecordBatch,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<(ReingestorOutputBufferKey, bool)> {
        let branch = batch.key.clone();
        let route = self
            .routes
            .get_mut(output_index)
            .verified("the output index came from this reingestor's route list");
        let should_flush = if let Some(buffer) = route.get_mut(&branch) {
            buffer.enqueue(batch, policy, clock, snapshot)?
        } else {
            let mut buffer = ReingestorBranchOutputBuffer::default();
            let should_flush = buffer.enqueue(batch, policy, clock, snapshot)?;
            route.insert(branch.clone(), buffer);
            should_flush
        };
        self.quiesce.add_batch();
        Ok((
            ReingestorOutputBufferKey {
                output_index,
                branch,
            },
            should_flush,
        ))
    }

    fn keys(&self) -> Vec<ReingestorOutputBufferKey> {
        self.routes
            .iter()
            .enumerate()
            .flat_map(|(output_index, branches)| {
                branches
                    .keys()
                    .cloned()
                    .map(move |branch| ReingestorOutputBufferKey {
                        output_index,
                        branch,
                    })
            })
            .collect()
    }

    fn get(&self, key: &ReingestorOutputBufferKey) -> &ReingestorBranchOutputBuffer {
        self.routes
            .get(key.output_index)
            .verified("the buffer key came from this reingestor's route list")
            .get(&key.branch)
            .verified("buffer keys are collected from the same route map immediately before use")
    }

    fn take(&mut self, key: &ReingestorOutputBufferKey) -> Vec<RelayRecordBatch> {
        let pending = self
            .routes
            .get_mut(key.output_index)
            .verified("the buffer key came from this reingestor's route list")
            .shift_remove(&key.branch)
            .verified("buffer keys are collected from the same route map immediately before use")
            .pending;
        self.quiesce.remove_batches(pending.len());
        pending
    }

    fn deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.routes
            .iter()
            .flat_map(IndexMap::values)
            .filter_map(|buffer| buffer.flush_timer.deadline())
            .collect()
    }
}

impl Runtime {
    /// Starts every planned reingestor input: the parametrized entrypoints of each reingestor once, then
    /// one task per input relay with that input's programs bound.
    ///
    /// Every entrypoint template is prepared and every input bound before anything starts, so a
    /// start that fails leaves no entrypoint or task running and registers no deferred consumer.
    pub(super) fn start_reingestor_runtimes(
        &self,
        deps: ExecutionBuildDeps<'_>,
        shutdown_tx: &watch::Sender<bool>,
        relays: RelayRuntimeHandles<'_>,
        inputs: Vec<PlannedReingestorInput>,
    ) -> error_stack::Result<ReingestorRuntimes, EntrypointBindingError> {
        /// One input bound for this node, with where its task will read its relay.
        struct BoundInput {
            bound: BoundReingestorInput,
            consumer: ReingestorInputConsumer,
        }

        let mut templates_by_reingestor =
            HashMap::<ReingestorName, HashMap<RelayName, IngestorRouteTemplate>>::default();
        let mut bound_inputs = Vec::with_capacity(inputs.len());
        for PlannedReingestorInput {
            plan,
            input,
            consumer,
        } in inputs
        {
            if !templates_by_reingestor.contains_key(&plan.name) {
                let templates = relays.route_templates(
                    ModelKind::Reingestor,
                    &ModelName::from(&plan.name),
                    Unit::SINGLE,
                    &plan.routes,
                    self.data_plane_settings().immediate_flush_minimum(),
                )?;
                templates_by_reingestor.insert(plan.name.clone(), templates);
            }
            let bound = deps.bind_reingestor_input(
                &plan,
                &input,
                self.data_plane_settings().immediate_flush_minimum(),
            )?;
            bound_inputs.push(BoundInput { bound, consumer });
        }

        let mut runtimes = ReingestorRuntimes::default();
        let mut senders_by_reingestor =
            HashMap::<ReingestorName, HashMap<RelayName, mpsc::Sender<EntrypointInput>>>::default();
        for (reingestor, templates) in templates_by_reingestor {
            let identifier = ModelName::from(&reingestor);
            let entrypoints =
                self.start_parametrized_entrypoint_runtimes(deps.domain, &identifier, templates);
            runtimes
                .parametrized_entrypoints
                .insert(identifier, entrypoints.runtimes);
            senders_by_reingestor.insert(reingestor, entrypoints.senders);
        }
        for BoundInput { bound, consumer } in bound_inputs {
            let senders = senders_by_reingestor
                .get(&bound.reingestor)
                .verified("the entrypoints of every bound reingestor were started above");
            let mut route_senders = HashMap::default();
            for route in &bound.routes {
                let sender = senders.get(&route.route.relay).verified(
                    "the entrypoints started above came from a template of every route of the \
                     plan this input was bound from",
                );
                route_senders.insert(route.route.relay.clone(), sender.clone());
            }
            let receiver = consumer.attach(bound.mode);
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&bound.reingestor));
            let task = self.spawn_reingestor_task(
                deps.domain,
                shutdown_tx,
                route_senders,
                bound,
                receiver,
            );
            runtimes.tasks.entry(identity).or_default().push(task);
        }
        Ok(runtimes)
    }

    pub(super) async fn evaluate_reingestor_output_events(
        &self,
        context: ReingestorDispatchContext<'_>,
        output: &BoundEntryRoute,
        output_index: usize,
        batch: &RelayRecordBatch,
        scope: &mut ProcessorOutputBatchScope,
    ) -> Result<
        (
            Vec<PendingProcessorOutputBatch>,
            Vec<PendingProcessorOutputMessageError>,
        ),
        PlannedGeneralFailure,
    > {
        let ReingestorDispatchContext {
            reingestor,
            remote_ack_timing,
            ..
        } = context;
        let operation = MessageErrorOperation::Set;
        let program = &output.program;
        let Some(output_schema) = scope.output_schemas[output_index].clone() else {
            let error = Report::new(PlannedGeneralError::OutputSchemaUnprepared {
                relay: output.relay.clone(),
            });
            return Err(PlannedGeneralFailure::new(error, batch.acks.clone()));
        };
        let execution_now = scope.execution_now;
        let executed = execute_filter_map_program_on_batch(
            ProgramRun {
                executor: self.executor(),
                now: execution_now,
                ack_timing: remote_ack_timing,
            },
            program,
            FilterMapBatchInputs {
                carrier: &batch.batch,
                namespace_batches: &[],
                keys: &batch.keys,
                side_inputs: &scope.side_inputs,
                ingest_metadata: None,
            },
            batch.acks.clone(),
            Some(&mut scope.shared),
        )
        .await?;
        let mut success_output_rows = Vec::new();
        let mut success_input_rows = Vec::new();
        let mut errors = Vec::new();
        for (output_row, input_row) in executed.selected_rows.iter().enumerate() {
            if let Some(side_error) = executed.batch.errors().row(output_row).first() {
                let partial_output = captured_partial_output(&executed.batch, output_row);
                let record = batch.runtime_row(input_row).map_err(|error| {
                    PlannedGeneralFailure::new(
                        error.change_context(PlannedGeneralError::MaterializeErrorInput {
                            operation,
                            row: input_row,
                        }),
                        batch.acks.clone(),
                    )
                })?;
                errors.push(PendingProcessorOutputMessageError {
                    row: input_row,
                    key: batch.keys[input_row].clone(),
                    record,
                    error: program.structured_side_error(
                        scope.execution_now,
                        format!(
                            "reingestor '{}' FILTER-MAP side error {}: {} at {}",
                            reingestor.as_str(),
                            side_error.code().as_str(),
                            side_error.reason,
                            side_error.span
                        ),
                        side_error.span,
                        MessageErrorOperation::Set,
                    ),
                    partial_output,
                    materialized_state: scope.state_snapshot.clone(),
                });
                continue;
            }
            success_output_rows.push(output_row);
            success_input_rows.push(input_row);
        }
        let output_batches = if success_output_rows.is_empty() {
            Vec::new()
        } else {
            let output_batch = vm_typed_batch_selected_rows_to_runtime_batch(
                &executed.batch,
                &success_output_rows,
            )
            .map_err(|error| {
                PlannedGeneralFailure::new(
                    error.change_context(PlannedGeneralError::MaterializeOutput { operation }),
                    batch.acks.clone(),
                )
            })?;
            if output_batch.schema().as_ref() != output_schema.arrow_schema().as_ref() {
                let error = Report::new(PlannedGeneralError::OutputSchemaMismatch {
                    relay: output.relay.clone(),
                });
                return Err(PlannedGeneralFailure::new(error, batch.acks.clone()));
            }
            let metadata = batch.metadata.take(&success_input_rows).verified(
                "the program selects rows of this batch, whose metadata has one entry for every \
                 row",
            );
            let keys = match &output.parametrization {
                BoundRouteParametrization::Inherited(_) => {
                    return Err(PlannedGeneralFailure::new(
                        Report::new(PlannedGeneralError::InheritedBranchConstruction),
                        batch.acks.clone(),
                    ));
                }
                BoundRouteParametrization::Unparametrized => {
                    vec![None; output_batch.batch().num_rows()]
                }
                BoundRouteParametrization::Constructed(branch_program) => {
                    let input_batch = batch.batch.take(&success_input_rows).map_err(|error| {
                        PlannedGeneralFailure::new(
                            error.change_context(PlannedGeneralError::SelectBranchInputs),
                            batch.acks.clone(),
                        )
                    })?;
                    let input_keys = success_input_rows
                        .iter()
                        .map(|row| batch.keys[*row].clone())
                        .collect::<Vec<_>>();
                    let outcomes = remote_ack_timing
                        .keep_alive_while_pending(
                            batch,
                            evaluate_output_branch_program(
                                ProgramRun {
                                    executor: self.executor(),
                                    now: execution_now,
                                    ack_timing: remote_ack_timing,
                                },
                                branch_program,
                                &input_batch,
                                &output_batch,
                                &input_keys,
                                &scope.side_inputs,
                                None,
                            ),
                        )
                        .await
                        .map_err(|error| PlannedGeneralFailure::new(error, batch.acks.clone()))?;
                    // A row whose branch cannot be constructed fails the reingestor's whole
                    // batch, which its error policy then reports.
                    let mut keys = Vec::with_capacity(outcomes.len());
                    for (input_row, outcome) in success_input_rows.iter().zip(outcomes) {
                        match outcome {
                            Ok(key) => keys.push(Some(key)),
                            Err(error) => {
                                let error = Report::new(error).change_context(
                                    PlannedGeneralError::BranchRow { row: *input_row },
                                );
                                return Err(PlannedGeneralFailure::new(error, batch.acks.clone()));
                            }
                        }
                    }
                    keys
                }
            };
            pending_output_batches_by_key(
                output_index,
                &success_input_rows,
                keys,
                output_batch,
                &metadata,
            )
            .map_err(|error| {
                PlannedGeneralFailure::new(
                    error.change_context(PlannedGeneralError::GroupByBranch),
                    batch.acks.clone(),
                )
            })?
        };

        Ok((output_batches, errors))
    }

    /// Dispatches one admitted batch through every reingestor output route.
    ///
    /// `materialized_values` is the snapshot resolved when the batch was admitted; `FROM WHERE`,
    /// the FILTER-MAP program and each route's branch program read it instead of re-reading the
    /// state store, so the whole batch observes one consistent view of its dependencies.
    ///
    /// Every wait of the batch ends at `reingestor_drop`, which releases as done what the batch
    /// still holds: each message once while the batch is whole, and each route's share of a
    /// message once after the batch was split into its routes, as the route buffers count it.
    async fn dispatch_reingestor_outputs(
        &self,
        context: ReingestorDispatchContext<'_>,
        input: &BoundReingestorInput,
        output_buffers: &mut ReingestorOutputBuffers,
        batch: RelayRecordBatch,
        materialized_values: &HashMap<String, RuntimeValue>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        if batch.message_count() == 0 {
            return ReingestorWorkEnd::Finished;
        }
        let mut batch = batch;
        let filters = [
            (&input.from_where, MessageErrorOperation::SourceWhere),
            (&input.filter_where, MessageErrorOperation::FilterWhere),
        ];
        for (filter, operation) in filters {
            let Some(program) = filter.as_ref() else {
                continue;
            };
            let filtered = self
                .filter_reingestor_batch(
                    context,
                    program,
                    operation,
                    batch,
                    materialized_values,
                    reingestor_drop,
                )
                .await;
            batch = match filtered {
                ReingestorFilter::Kept(filtered) => filtered,
                ReingestorFilter::Settled => return ReingestorWorkEnd::Finished,
                ReingestorFilter::Dropped => return ReingestorWorkEnd::Dropped,
            };
            if batch.message_count() == 0 {
                return ReingestorWorkEnd::Finished;
            }
        }

        let evaluation = self
            .evaluate_reingestor_routes(
                context,
                input,
                &batch,
                materialized_values,
                reingestor_drop,
            )
            .await;
        let routed = match evaluation {
            ReingestorRouteEvaluation::Evaluated(routed) => routed,
            ReingestorRouteEvaluation::Failed => return ReingestorWorkEnd::Finished,
            ReingestorRouteEvaluation::Dropped => {
                // Route evaluation borrows the batch and resolves none of its shares, so the drop
                // finds the batch whole.
                reingestor_drop.release_batch(batch);
                return ReingestorWorkEnd::Dropped;
            }
        };
        let ReingestorRoutedBatch {
            output_relays,
            pending_batches,
            pending_errors,
            execution_now,
        } = routed;
        let split = self.split_reingestor_shares(
            context,
            batch,
            output_relays.len(),
            pending_batches,
            pending_errors,
        );
        let Some(split) = split else {
            return ReingestorWorkEnd::Finished;
        };
        let ReingestorSplitBatch {
            batches_by_output,
            mut error_shares,
            errors,
        } = split;
        let errors_end = self
            .handle_reingestor_route_errors(
                context,
                errors,
                &mut error_shares,
                execution_now,
                reingestor_drop,
            )
            .await;
        if errors_end == ReingestorWorkEnd::Dropped {
            // The outputs the routes built were not buffered yet: each is one route's share of its
            // messages, released as done.
            for batch in batches_by_output.into_iter().flatten() {
                reingestor_drop.release_batch(batch);
            }
            return ReingestorWorkEnd::Dropped;
        }
        self.enqueue_reingestor_outputs(
            context,
            input,
            &output_relays,
            output_buffers,
            batches_by_output,
            reingestor_drop,
        )
        .await
    }

    /// Runs every route of the reingestor over `batch`, which each run only borrows, and gathers
    /// what the routes built and the errors of their rows. A drop that ends a route's wait for a
    /// worker or for memory answers [`ReingestorRouteEvaluation::Dropped`] with the batch whole.
    async fn evaluate_reingestor_routes(
        &self,
        context: ReingestorDispatchContext<'_>,
        input: &BoundReingestorInput,
        batch: &RelayRecordBatch,
        materialized_values: &HashMap<String, RuntimeValue>,
        reingestor_drop: &ReingestorDrop,
    ) -> ReingestorRouteEvaluation {
        let ReingestorDispatchContext {
            routing,
            domain,
            reingestor,
            general_error_policy,
            execution_now,
            ..
        } = context;
        let output_relays = input
            .routes
            .iter()
            .map(|output| output.route.relay.clone())
            .collect::<Vec<_>>();

        let mut output_schemas = Vec::with_capacity(output_relays.len());
        for relay in &output_relays {
            match relay_schema_for_routing(routing, domain, relay) {
                Ok(schema) => output_schemas.push(Some(schema)),
                Err(error) => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        general_error_policy,
                        batch.acks.iter(),
                        &error,
                    );
                    return ReingestorRouteEvaluation::Failed;
                }
            }
        }
        let mut scope = ProcessorOutputBatchScope {
            state_snapshot: relay_state_snapshot_from_side_inputs(materialized_values),
            side_inputs: materialized_values.clone(),
            execution_now,
            output_schemas,
            shared: SharedBatchColumns::default(),
        };

        let mut pending_batches = Vec::new();
        let mut pending_errors = Vec::new();
        for (output_index, output) in input.routes.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let evaluation = reingestor_drop.cut(|| {
                self.evaluate_reingestor_output_events(
                    context,
                    &output.route,
                    output_index,
                    batch,
                    &mut scope,
                )
            });
            let Some(evaluated) = evaluation.await else {
                return ReingestorRouteEvaluation::Dropped;
            };
            let (batches, errors) = match evaluated {
                Ok(events) => events,
                Err(failure) => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        general_error_policy,
                        failure.acks.iter(),
                        &failure.error,
                    );
                    return ReingestorRouteEvaluation::Failed;
                }
            };
            pending_batches.extend(batches);
            for error in errors {
                pending_errors.push(ReingestorRouteError {
                    output_index,
                    error,
                });
            }
        }
        ReingestorRouteEvaluation::Evaluated(ReingestorRoutedBatch {
            output_relays,
            pending_batches,
            pending_errors,
            execution_now: scope.execution_now,
        })
    }

    /// Splits the share each message of `batch` holds among the route outputs and route errors
    /// that carry its row: one share for every delivery, the message's own one first. A message no
    /// route carries is acknowledged. Answers nothing once a failure resolved the batch's shares.
    fn split_reingestor_shares(
        &self,
        context: ReingestorDispatchContext<'_>,
        batch: RelayRecordBatch,
        route_count: usize,
        pending_batches: Vec<PendingProcessorOutputBatch>,
        pending_errors: Vec<ReingestorRouteError>,
    ) -> Option<ReingestorSplitBatch> {
        let ReingestorDispatchContext {
            domain,
            reingestor,
            general_error_policy,
            ..
        } = context;
        let mut delivery_counts = vec![0usize; batch.acks.len()];
        for pending_batch in &pending_batches {
            for row in &pending_batch.input_rows {
                delivery_counts[*row] += 1;
            }
        }
        for route_error in &pending_errors {
            delivery_counts[route_error.error.row] += 1;
        }

        let RelayRecordBatch { acks, .. } = batch;
        let mut ack_queues = Vec::with_capacity(delivery_counts.len());
        for (row, ack) in acks.into_iter().enumerate() {
            let delivery_count = delivery_counts[row];
            if delivery_count == 0 {
                ack.ack_success();
                ack_queues.push(VecDeque::new());
                continue;
            }
            let mut queue = VecDeque::with_capacity(delivery_count);
            for _ in 1..delivery_count {
                queue.push_back(ack.attached());
            }
            queue.push_front(ack);
            ack_queues.push(queue);
        }

        let mut batches_by_output = vec![Vec::new(); route_count];
        for pending_batch in pending_batches {
            let mut batch_acks = Vec::with_capacity(pending_batch.input_rows.len());
            for row in &pending_batch.input_rows {
                let Some(acks) = ack_queues[*row].pop_front() else {
                    continue;
                };
                batch_acks.push(acks);
            }
            if batch_acks.len() != pending_batch.input_rows.len() {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    batch_acks.iter(),
                    &Report::new(ProcessorOutputError::SelectedRowAcks),
                );
                return None;
            }
            let output_index = pending_batch.output_index;
            let error_acks = batch_acks.clone();
            match pending_batch.into_relay_batch(batch_acks) {
                Ok(batch) => batches_by_output[output_index].push(batch),
                Err(error) => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        general_error_policy,
                        error_acks.iter(),
                        &error,
                    );
                    return None;
                }
            }
        }
        // Every output took its shares, so what is left are the shares of the route errors.
        Some(ReingestorSplitBatch {
            batches_by_output,
            error_shares: ack_queues,
            errors: pending_errors,
        })
    }

    /// Offers the error of every row a route rejected to that route's arms, each with the share of
    /// the row `error_shares` keeps for it. A drop that ends an arm's wait ends here too: the
    /// shares of the errors not offered yet are released as done, each one route's share of its
    /// message.
    async fn handle_reingestor_route_errors(
        &self,
        context: ReingestorDispatchContext<'_>,
        errors: Vec<ReingestorRouteError>,
        error_shares: &mut [VecDeque<AckSet>],
        execution_now: Timestamp,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorDispatchContext {
            routing,
            domain,
            reingestor,
            ..
        } = context;
        let node = ModelName::from(reingestor);
        for ReingestorRouteError {
            output_index,
            error,
        } in errors
        {
            let Some(acks) = error_shares[error.row].pop_front() else {
                continue;
            };
            if reingestor_drop.is_requested() {
                reingestor_drop.release_shares([&acks]);
                reingestor_drop.release_shares(error_shares.iter().flatten());
                return ReingestorWorkEnd::Dropped;
            }
            let outcome = self
                .handle_structured_message_error_until_dropped(
                    MessageErrorHandling {
                        routing: Some(routing),
                        domain,
                        node_kind: ModelKind::Reingestor,
                        node: &node,
                        arms: Some(ErrorArmsSite::Route(output_index)),
                        message: RelayMessage {
                            key: error.key,
                            record: error.record,
                            acks,
                        },
                        error: error.error,
                        partial_output: error.partial_output,
                        materialized_state: error.materialized_state,
                        ingest_metadata: None,
                        execution_now,
                    },
                    reingestor_drop.requested(),
                )
                .await;
            if outcome == MessageErrorOutcome::Dropped {
                // The arm released its row's shares itself.
                reingestor_drop.count_released(1);
                reingestor_drop.release_shares(error_shares.iter().flatten());
                return ReingestorWorkEnd::Dropped;
            }
        }
        ReingestorWorkEnd::Finished
    }

    /// Buffers what every route built, in route order, and hands a buffer to its route's entry
    /// point as soon as its flush policy says so. A drop that ends a hand-over's wait for room
    /// releases as done the outputs not buffered yet; what the buffers hold stays there for the
    /// drop to release.
    async fn enqueue_reingestor_outputs(
        &self,
        context: ReingestorDispatchContext<'_>,
        input: &BoundReingestorInput,
        output_relays: &[RelayName],
        output_buffers: &mut ReingestorOutputBuffers,
        batches_by_output: Vec<Vec<RelayRecordBatch>>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorDispatchContext {
            domain,
            reingestor,
            general_error_policy,
            parametrized_senders,
            domain_clock,
            ..
        } = context;
        let flush_snapshot = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                // The clock failed for every route at once, so the output all of them built fails
                // as one.
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    batches_by_output
                        .iter()
                        .flatten()
                        .flat_map(|batch| batch.acks.iter()),
                    &error.change_context(RouteOutputError::BufferClock),
                );
                return ReingestorWorkEnd::Finished;
            }
        };
        let mut outputs = batches_by_output.into_iter().enumerate();
        while let Some((output_index, batches)) = outputs.next() {
            nervix_primitives::task::consume_budget().await;
            let relay = &output_relays[output_index];
            if !parametrized_senders.contains_key(relay) {
                for batch in batches {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        general_error_policy,
                        batch.acks.iter(),
                        &Report::new(RouteOutputError::MissingEntrypoint {
                            relay: relay.clone(),
                        }),
                    );
                }
                continue;
            }
            let policy = input.routes[output_index].flush_policy;
            let mut batches = batches.into_iter();
            while let Some(batch) = batches.next() {
                let batch_acks = batch.acks.clone();
                let (key, should_flush) = match output_buffers.enqueue(
                    output_index,
                    batch,
                    policy,
                    domain_clock,
                    &flush_snapshot,
                ) {
                    Ok(enqueued) => enqueued,
                    Err(error) => {
                        self.handle_internal_processor_error_for_acks(
                            domain,
                            ModelKind::Reingestor,
                            reingestor,
                            general_error_policy,
                            batch_acks.iter(),
                            &error.change_context(RouteOutputError::StartFlushDeadline {
                                relay: relay.clone(),
                            }),
                        );
                        continue;
                    }
                };
                if !should_flush {
                    continue;
                }
                let pending = output_buffers.take(&key);
                let flushed = self
                    .flush_reingestor_output(
                        context.output_flush(),
                        relay,
                        pending,
                        reingestor_drop,
                    )
                    .await;
                if flushed == ReingestorWorkEnd::Dropped {
                    for batch in batches.chain(outputs.flat_map(|(_, later)| later)) {
                        reingestor_drop.release_batch(batch);
                    }
                    return ReingestorWorkEnd::Dropped;
                }
            }
        }
        ReingestorWorkEnd::Finished
    }

    /// Hands `pending`, what one route buffered for one branch, to the route's entry point as one
    /// batch.
    ///
    /// The hand-over first waits for room in the entry point, holding the batch, and sends it as
    /// soon as room is reserved; a drop that ends the wait releases the batch as done.
    async fn flush_reingestor_output(
        &self,
        context: ReingestorOutputFlushContext<'_>,
        output_relay: &RelayName,
        pending: Vec<RelayRecordBatch>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorOutputFlushContext {
            domain,
            reingestor,
            mode,
            general_error_policy,
            parametrized_senders,
            ..
        } = context;
        if pending.is_empty() {
            return ReingestorWorkEnd::Finished;
        }
        let pending_acks = pending
            .iter()
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect::<Vec<_>>();
        let forwarded = match RelayRecordBatch::concat(pending) {
            Ok(batch) => batch,
            Err(error) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    pending_acks.iter(),
                    &error.change_context(RouteOutputError::Concatenate {
                        relay: output_relay.clone(),
                    }),
                );
                return ReingestorWorkEnd::Finished;
            }
        };
        let Some(parametrized_sender) = parametrized_senders.get(output_relay) else {
            self.handle_internal_processor_error_for_acks(
                domain,
                ModelKind::Reingestor,
                reingestor,
                general_error_policy,
                forwarded.acks.iter(),
                &Report::new(RouteOutputError::MissingEntrypoint {
                    relay: output_relay.clone(),
                }),
            );
            return ReingestorWorkEnd::Finished;
        };
        // A reservation takes nothing from the batch, so a drop that ends its wait for room finds
        // the batch whole; a reserved place takes the batch at once.
        let Some(reserved) = reingestor_drop.cut(|| parametrized_sender.reserve()).await else {
            reingestor_drop.release_batch(forwarded);
            return ReingestorWorkEnd::Dropped;
        };
        match reserved {
            Ok(place) => place.send(forwarded),
            Err(_closed) => {
                if mode == AckMode::Detached {
                    for ack in forwarded.acks {
                        ack.ack_success();
                    }
                    return ReingestorWorkEnd::Finished;
                }
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    forwarded.acks.iter(),
                    &Report::new(RouteOutputError::Forward {
                        relay: output_relay.clone(),
                    }),
                );
            }
        }
        ReingestorWorkEnd::Finished
    }

    async fn flush_reingestor_outputs(
        &self,
        context: ReingestorOutputFlushContext<'_>,
        routes: &[BoundReingestorRoute],
        output_buffers: &mut ReingestorOutputBuffers,
        flush: ReingestorOutputFlush,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let snapshot = match flush {
            ReingestorOutputFlush::Due => match context.domain_clock.snapshot() {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    // The clock failed for every route at once, so the output all of them hold
                    // fails as one.
                    let mut acks = Vec::new();
                    for key in output_buffers.keys() {
                        nervix_primitives::task::consume_budget().await;
                        let pending = output_buffers.take(&key);
                        acks.extend(pending.iter().flat_map(|batch| batch.acks.iter().cloned()));
                    }
                    self.handle_internal_processor_error_for_acks(
                        context.domain,
                        ModelKind::Reingestor,
                        context.reingestor,
                        context.general_error_policy,
                        acks.iter(),
                        &error.change_context(RouteOutputError::ReleaseClock),
                    );
                    return ReingestorWorkEnd::Finished;
                }
            },
            ReingestorOutputFlush::All => None,
        };
        let keys = output_buffers.keys();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            let relay = &routes
                .get(key.output_index)
                .verified("the buffer key came from this reingestor's route list")
                .route
                .relay;
            let should_flush = if let Some(snapshot) = &snapshot {
                match output_buffers
                    .get(&key)
                    .flush_timer
                    .is_due(context.domain_clock, snapshot)
                {
                    Ok(due) => due,
                    Err(error) => {
                        let pending = output_buffers.take(&key);
                        let acks = pending
                            .iter()
                            .flat_map(|batch| batch.acks.iter().cloned())
                            .collect::<Vec<_>>();
                        self.handle_internal_processor_error_for_acks(
                            context.domain,
                            ModelKind::Reingestor,
                            context.reingestor,
                            context.general_error_policy,
                            acks.iter(),
                            &error.change_context(RouteOutputError::InspectFlushDeadline {
                                relay: relay.clone(),
                            }),
                        );
                        continue;
                    }
                }
            } else {
                true
            };
            if !should_flush {
                continue;
            }
            let pending = output_buffers.take(&key);
            let flushed = self
                .flush_reingestor_output(context, relay, pending, reingestor_drop)
                .await;
            if flushed == ReingestorWorkEnd::Dropped {
                // What the other keys hold stays in the buffers, which the drop releases.
                return ReingestorWorkEnd::Dropped;
            }
        }
        ReingestorWorkEnd::Finished
    }

    /// Applies one of the reingestor's input predicates to an admitted batch, handling each message
    /// error it reports under `operation`, and returns the messages that pass it.
    ///
    /// The predicate's program borrows the batch and resolves none of its shares while it waits
    /// for a worker or for memory, so a drop that ends the wait finds the batch whole and
    /// releases it as done.
    pub(super) async fn filter_reingestor_batch(
        &self,
        context: ReingestorDispatchContext<'_>,
        program: &CompiledProgramWithMaterializedInterest,
        operation: MessageErrorOperation,
        batch: RelayRecordBatch,
        materialized_values: &HashMap<String, RuntimeValue>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorFilter {
        let ReingestorDispatchContext {
            domain,
            reingestor,
            general_error_policy,
            execution_now,
            routing,
            remote_ack_timing,
            ..
        } = context;
        let run = ProgramRun {
            executor: self.executor(),
            now: execution_now,
            ack_timing: remote_ack_timing,
        };
        let execution = reingestor_drop
            .cut(|| execute_filter_map_plan(run, operation, program, &batch, materialized_values));
        let execution = match execution.await {
            Some(Ok(execution)) => execution,
            Some(Err(error)) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    batch.acks.iter(),
                    &error,
                );
                return ReingestorFilter::Settled;
            }
            None => {
                reingestor_drop.release_batch(batch);
                return ReingestorFilter::Dropped;
            }
        };
        let settlement = FilterMapSettlement {
            now: execution_now,
            processor_kind: "reingestor",
            processor: ModelName::from(reingestor),
            operation,
            program,
            side_inputs: materialized_values,
        };
        let plan = match settle_filter_map_plan(settlement, batch, execution) {
            Ok(plan) => plan,
            Err(failure) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    failure.acks.iter(),
                    &failure.error,
                );
                return ReingestorFilter::Settled;
            }
        };
        let FilterMapPlan {
            batch: kept,
            message_errors,
        } = plan;
        let node = ModelName::from(reingestor);
        let mut message_errors = message_errors.into_iter();
        while let Some(error) = message_errors.next() {
            nervix_primitives::task::consume_budget().await;
            if reingestor_drop.is_requested() {
                // The rejected rows not offered yet and the rows the predicate kept are still the
                // reingestor's: each is one message, released as done.
                reingestor_drop.release_shares([&error.message.acks]);
                reingestor_drop.release_planned_errors(message_errors);
                if let Some(kept) = kept {
                    reingestor_drop.release_batch(kept);
                }
                return ReingestorFilter::Dropped;
            }
            let outcome = self
                .handle_structured_message_error_until_dropped(
                    MessageErrorHandling {
                        routing: Some(routing),
                        domain,
                        node_kind: ModelKind::Reingestor,
                        node: &node,
                        arms: None,
                        message: error.message,
                        error: error.error,
                        partial_output: error.partial_output,
                        materialized_state: error.materialized_state,
                        ingest_metadata: None,
                        execution_now: error.execution_now,
                    },
                    reingestor_drop.requested(),
                )
                .await;
            if outcome == MessageErrorOutcome::Dropped {
                // The handling released its row's shares itself.
                reingestor_drop.count_released(1);
                reingestor_drop.release_planned_errors(message_errors);
                if let Some(kept) = kept {
                    reingestor_drop.release_batch(kept);
                }
                return ReingestorFilter::Dropped;
            }
        }
        match kept {
            Some(kept) => ReingestorFilter::Kept(kept),
            None => ReingestorFilter::Settled,
        }
    }

    /// Starts the task that runs one bound reingestor input over the batches `receiver` delivers,
    /// handing each route's records to the parametrized entrypoint `task_parametrized_senders` names for
    /// its relay.
    ///
    /// The task answers a drop of the reingestor apart from the batch it runs: every wait of the
    /// batch ends at the drop, which releases as done what the task holds and answers what it
    /// released.
    fn spawn_reingestor_task(
        &self,
        domain: &DomainName,
        shutdown_tx: &watch::Sender<bool>,
        task_parametrized_senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
        input: BoundReingestorInput,
        receiver: RelayRuntimeFanIn,
    ) -> ReingestorTask {
        let metrics_dirty =
            self.branch_metrics_mark(domain, ModelKind::Reingestor, &input.reingestor);
        let task_domain = domain.clone();
        let task_reingestor = input.reingestor.clone();
        let task_from_relay = input.relay.clone();
        let task_mode = input.mode;
        let task_general_error_policy = GeneralErrorPolicy::Log;
        let quiesce_counters = self.node_quiesce_counters(
            domain,
            NodeRef::new(ModelKind::Reingestor, &input.reingestor),
        );
        let runtime = self.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let mut reingestor_drop =
            ReingestorDrop::watching(self.reingestor_discard_receiver(domain, &input.reingestor));
        let accepted_input =
            DomainNodeRef::node_in(domain.clone(), ModelKind::Reingestor, &input.reingestor);
        let force_flush = self.force_flush_participant(domain, quiesce_counters.clone());
        let dispatcher = self.inner.remote_dispatcher.load();
        let input_metrics = self.inner.metrics.resolve_node_input_metrics(
            domain,
            ModelKind::Reingestor,
            &ModelName::from(&input.reingestor),
            &task_from_relay,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            None,
        );

        let task = nervix_primitives::task::spawn(async move {
            // The installation that started this reingestor publishes its domain's routing once
            // the whole domain is in place. A stop of the reingestor, a drop of it, or the domain
            // dropping its sender, ends the wait.
            let mut routing_shutdown = shutdown_rx.clone();
            let routing_stop = task_stop.clone();
            let routing_dropped = reingestor_drop.requested().clone();
            let stopped = async move {
                nervix_primitives::select! {
                    signalled = routing_shutdown.wait_for(|stopped| *stopped) => {
                        signalled.discarded(
                            "a signalled stop and a dropped domain sender both end the wait",
                        );
                    }
                    () = routing_stop.cancelled() => {}
                    () = routing_dropped.cancelled() => {}
                }
            };
            let Some(shared_routing) = runtime.wait_for_domain_routing(&task_domain, stopped).await
            else {
                if reingestor_drop.is_requested() {
                    // The task took nothing yet: what its relay delivered to it is all it holds.
                    let mut receiver = receiver;
                    for batch in receiver.depart_releasing() {
                        reingestor_drop.release_batch(batch);
                    }
                    reingestor_drop.answer().await;
                }
                return;
            };
            let mut routing = DomainRoutingCache::new(shared_routing);
            let remote_ack_timing = runtime.remote_ack_timing().clone();
            let domain_clock = match runtime.bind_domain_clock(&task_domain) {
                Ok(clock) => clock,
                Err(error) => {
                    runtime.events().report_error(format!(
                        "reingestor '{}' in domain '{}' could not bind its clock: {error:#}",
                        task_reingestor.as_str(),
                        task_domain.as_str(),
                    ));
                    return;
                }
            };
            let mut task_output_buffers =
                ReingestorOutputBuffers::new(input.routes.len(), quiesce_counters.clone());
            let output_flush_context = ReingestorOutputFlushContext {
                domain: &task_domain,
                reingestor: &task_reingestor,
                mode: task_mode,
                general_error_policy: &task_general_error_policy,
                parametrized_senders: &task_parametrized_senders,
                domain_clock: &domain_clock,
            };
            let interaction_input = match input.collect_policy {
                Some(policy) => RelayInteractionInput::collecting(
                    task_from_relay.clone(),
                    receiver,
                    policy,
                    domain_clock.clone(),
                ),
                None => RelayInteractionInput::immediate(task_from_relay.clone(), receiver),
            };
            let mut interaction = RelayInteraction::with_stop(
                vec![interaction_input],
                shutdown_rx,
                Some(force_flush),
                Some(quiesce_counters.clone()),
                task_stop.clone(),
            )
            .verified(
                "the registry validated this input, and a non-empty input list builds an \
                 interaction",
            );
            loop {
                nervix_primitives::task::consume_budget().await;
                let output_deadlines = task_output_buffers.deadlines();
                let has_output_deadlines = !output_deadlines.is_empty();
                let work = nervix_primitives::select! {
                    () = reingestor_drop.requested().cancelled() => break,
                    result = wait_for_branch_buffer_deadlines(&domain_clock, output_deadlines),
                        if has_output_deadlines =>
                    {
                        if let Err(error) = result {
                            runtime.events().report_error(format!(
                                "reingestor '{}' in domain '{}' could not wait for an output \
                                 flush deadline: {error:#}",
                                task_reingestor.as_str(),
                                task_domain.as_str(),
                            ));
                            break;
                        }
                        let flushed = runtime
                            .flush_reingestor_outputs(
                                output_flush_context,
                                &input.routes,
                                &mut task_output_buffers,
                                ReingestorOutputFlush::Due,
                                &mut reingestor_drop,
                            )
                            .await;
                        if flushed == ReingestorWorkEnd::Dropped {
                            break;
                        }
                        continue;
                    }
                    work = interaction.next(RuntimeWake::never()) => work,
                };
                let work = match work {
                    Ok(work) => work,
                    Err(failure) => {
                        runtime.handle_internal_processor_error_for_acks(
                            &task_domain,
                            ModelKind::Reingestor,
                            &task_reingestor,
                            &task_general_error_policy,
                            [&failure.acks],
                            &failure.error,
                        );
                        continue;
                    }
                };
                let (event, mut work) = work.into_parts();
                let ended = match event {
                    RelayInteractionEvent::Stopped(reason) => {
                        debug!(
                            domain = task_domain.as_str(),
                            reingestor = task_reingestor.as_str(),
                            ?reason,
                            "reingestor relay interaction stopped"
                        );
                        break;
                    }
                    RelayInteractionEvent::Wake => {
                        runtime
                            .flush_reingestor_outputs(
                                output_flush_context,
                                &input.routes,
                                &mut task_output_buffers,
                                ReingestorOutputFlush::Due,
                                &mut reingestor_drop,
                            )
                            .await
                    }
                    RelayInteractionEvent::ForceFlush(completion) => {
                        let flushed = runtime
                            .flush_reingestor_outputs(
                                output_flush_context,
                                &input.routes,
                                &mut task_output_buffers,
                                ReingestorOutputFlush::All,
                                &mut reingestor_drop,
                            )
                            .await;
                        // A drop that ended the flush released what it was to flush, so the flush
                        // is complete either way.
                        completion.complete();
                        flushed
                    }
                    RelayInteractionEvent::Command(command) => match command {},
                    RelayInteractionEvent::Batch {
                        relay: input_relay,
                        batch,
                    } => {
                        debug_assert_eq!(input_relay, task_from_relay);
                        // Delivery latency compares the batch's domain ingestion watermarks
                        // against the domain time at which this input was accepted, so both
                        // operands stay in the domain's logical coordinate.
                        let accepted_at = match domain_clock.snapshot() {
                            Ok(snapshot) => snapshot.now(),
                            Err(error) => {
                                runtime.handle_internal_processor_error_for_acks(
                                    &task_domain,
                                    ModelKind::Reingestor,
                                    ModelName::from(&task_reingestor),
                                    &task_general_error_policy,
                                    batch.acks.iter(),
                                    &error.change_context(ReingestorError::AcceptedInputClock),
                                );
                                continue;
                            }
                        };
                        input_metrics.observe_delivery(&batch.delivery_observation(accepted_at));
                        metrics_dirty.mark();
                        let wait_for_required_state = !interaction.is_terminal_drain();
                        let batch_run = runtime.run_reingestor_batch(
                            ReingestorBatchRun {
                                handles: MaterializedDomainHandles {
                                    routing: &mut routing,
                                    domain_clock: &domain_clock,
                                    domain: &task_domain,
                                },
                                input: &input,
                                wait: MaterializedBatchWaitContext {
                                    shutdown_rx: interaction.shutdown_receiver(),
                                    stop: Some(&task_stop),
                                    wait_for_required_state,
                                    quiesce_work: work.as_mut(),
                                },
                                reingestor: &task_reingestor,
                                mode: task_mode,
                                general_error_policy: &task_general_error_policy,
                                parametrized_senders: &task_parametrized_senders,
                                remote_ack_timing: &remote_ack_timing,
                                output_buffers: &mut task_output_buffers,
                            },
                            batch,
                            &mut reingestor_drop,
                        );
                        runtime
                            .inner
                            .fault_injection
                            .run_accepted_processor_input(&accepted_input, batch_run)
                            .await
                    }
                };
                if ended == ReingestorWorkEnd::Dropped {
                    break;
                }
            }
            if !reingestor_drop.is_requested() {
                let flushed = runtime
                    .flush_reingestor_outputs(
                        output_flush_context,
                        &input.routes,
                        &mut task_output_buffers,
                        ReingestorOutputFlush::All,
                        &mut reingestor_drop,
                    )
                    .await;
                if flushed == ReingestorWorkEnd::Finished {
                    return;
                }
            }
            // A drop destroys the reingestor at once: what it took in and has not handed on is
            // released as done, and nothing more is published.
            reingestor_drop.release_held_work(&mut interaction, &mut task_output_buffers);
            reingestor_drop.answer().await;
        });
        ReingestorTask { stop, task }
    }

    /// Runs one batch the task's relay delivered: resolves the materialized state its routes read,
    /// then dispatches it through every route. Every wait of the batch ends at the drop, which
    /// releases as done what the batch still holds.
    async fn run_reingestor_batch(
        &self,
        run: ReingestorBatchRun<'_>,
        batch: RelayRecordBatch,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorBatchRun {
            handles,
            input,
            wait,
            reingestor,
            mode,
            general_error_policy,
            parametrized_senders,
            remote_ack_timing,
            output_buffers,
        } = run;
        let MaterializedDomainHandles {
            routing,
            domain_clock,
            domain,
        } = handles;
        // The resolution resolves the batch's shares only as it ends, so a drop that ends its wait
        // finds every one still held, as these copies of them.
        let dependency_error_acks = batch.acks.clone();
        let resolution = reingestor_drop.cut(|| {
            self.resolve_materialized_dependencies_for_batch(
                MaterializedDomainHandles {
                    routing: &mut *routing,
                    domain_clock,
                    domain,
                },
                &input.relay,
                &input.materialized_state,
                batch,
                wait,
            )
        });
        let resolved = match resolution.await {
            Some(Ok(Some(resolved))) => resolved,
            Some(Ok(None)) => return ReingestorWorkEnd::Finished,
            Some(Err(error)) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    general_error_policy,
                    dependency_error_acks.iter(),
                    &error,
                );
                return ReingestorWorkEnd::Finished;
            }
            None => {
                reingestor_drop.release_shares(&dependency_error_acks);
                return ReingestorWorkEnd::Dropped;
            }
        };
        let (batch, materialized_values, execution_now) = resolved;
        self.dispatch_reingestor_outputs(
            ReingestorDispatchContext {
                routing: routing.load(),
                domain,
                reingestor,
                mode,
                general_error_policy,
                parametrized_senders,
                domain_clock,
                execution_now,
                remote_ack_timing,
            },
            input,
            output_buffers,
            batch,
            &materialized_values,
            reingestor_drop,
        )
        .await
    }

    /// The signal by which a drop asks every task of `reingestor` in `domain` to destroy itself,
    /// shared by the tasks of each of its inputs.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a reingestor task takes its drop signal once, as it starts"
        )
    )]
    fn reingestor_discard_receiver(
        &self,
        domain: &DomainName,
        reingestor: &ReingestorName,
    ) -> watch::Receiver<Option<ReingestorDiscardAnswer>> {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Reingestor, reingestor);
        self.inner
            .reingestor_discards
            .entry(key)
            .or_insert_with(|| watch::channel(None).0)
            .subscribe()
    }

    /// Asks every running task of `reingestor` in `domain` to destroy itself, and answers what
    /// they released as done. A task that does not answer within the stop grace answers nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the drop that destroys the reingestor signals its tasks once"
        )
    )]
    pub(super) async fn discard_reingestor_tasks(
        &self,
        domain: &DomainName,
        reingestor: &NodeRef,
        tasks: usize,
    ) -> entity_drop::DiscardedWorkCounts {
        let mut released = entity_drop::DiscardedWorkCounts::default();
        let key = DomainNodeRef::new(domain.clone(), reingestor.clone());
        let Some((_, signal)) = self.inner.reingestor_discards.remove(&key) else {
            return released;
        };
        let Some(capacity) = std::num::NonZeroUsize::new(tasks) else {
            return released;
        };
        let (answer, mut answers) = mpsc::channel(capacity.get());
        signal.send_replace(Some(answer));
        let deadline = Instant::now() + self.task_stop_grace();
        for _ in 0..tasks {
            nervix_primitives::task::consume_budget().await;
            match nervix_primitives::time::timeout_at(deadline, answers.recv()).await {
                Ok(Some(task_released)) => released.merge(task_released),
                Ok(None) | Err(_) => break,
            }
        }
        released
    }
}

/// Where a reingestor task a drop destroys answers what it released as done.
pub(super) type ReingestorDiscardAnswer = mpsc::Sender<entity_drop::DiscardedWorkCounts>;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use ahash::HashMap;
    use nervix_models::{
        AckMode, CreateReingestor, GeneralErrorPolicy, ModelKind, NodeRef, ParseAsType,
        ProcessorInputs, ProcessorOutputs, ReingestorName, RelayName,
    };
    use nervix_primitives::{
        sync::{Arc, mpsc, watch},
        time::timeout,
    };

    use super::*;
    use crate::{
        runtime::{
            RuntimeEvent,
            branch_runtime::{
                BranchExecutionDispatchContext, BranchExecutionRuntime, IngestorRouteTask,
            },
        },
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{RuntimeValue, test_runtime_row},
    };
    #[nervix_primitives::test]
    async fn reingestor_parametrized_entrypoint_splits_precomputed_keys_with_arrow_filters() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let root_relay = named("tenant_orders");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(
            TWO_ITEM_TEST_CHANNEL_CAPACITY,
        ));
        let mut fan_in =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayBranchPresences::single(Arc::new(BranchPresence::new())),
            nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &root_relay,
                Unit::SINGLE,
                services.clone(),
                RelayRetention::default(),
            )
            .expect("a whole relay schedules its single unit");
        let schema = test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::U32)]);
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Reingestor,
                    named::<ModelName>("tenant_partition"),
                ),
                Unit::SINGLE,
            ),
            root_relay: root_relay.clone(),
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            general_error_policy: GeneralErrorPolicy::Log,
            relays: [(
                root_relay.clone(),
                RelayProcessorRelayTemplate {
                    services: services.clone(),
                },
            )]
            .into_iter()
            .collect(),
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        let inputs = [
            RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("tenant", "acme"),
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("value".to_string(), RuntimeValue::U32(1)),
                ]),
                AckSet::empty(),
            )
            .expect("acme batch should build"),
            RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("tenant", "beta"),
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("beta".to_string()),
                    ),
                    ("value".to_string(), RuntimeValue::U32(2)),
                ]),
                AckSet::empty(),
            )
            .expect("beta batch should build"),
            RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("tenant", "acme"),
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("value".to_string(), RuntimeValue::U32(3)),
                ]),
                AckSet::empty(),
            )
            .expect("second acme batch should build"),
        ];
        let route_runtime = IngestorRouteRuntime::new(
            runtime,
            domain,
            named("tenant_partition"),
            IngestorRouteTemplate {
                branch: template,
                ack_boundary: BranchAckBoundary::Reingestor(AckMode::Attached),
                flush_policy: RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
            },
            Duration::from_secs(30),
        );
        let expected_message_count = inputs.len();
        for input in inputs {
            route_runtime
                .sender()
                .send(input)
                .await
                .expect("reingestor route should accept input");
        }

        let outputs = timeout(Duration::from_secs(1), async {
            let mut outputs = Vec::new();
            let mut received_message_count = 0;
            while received_message_count < expected_message_count {
                let output = fan_in
                    .recv()
                    .await
                    .expect("runtime consumer should remain open");
                received_message_count += output.batch.batch().num_rows();
                outputs.push(output);
            }
            outputs
        })
        .await
        .expect("all output rows should arrive");

        let mut output_rows = outputs
            .iter()
            .flat_map(|output| {
                (0..output.batch.batch().num_rows()).map(|row| {
                    (
                        key_label(&output.key).to_string(),
                        output
                            .batch
                            .row_to_json_string(row)
                            .expect("output row should serialize"),
                    )
                })
            })
            .collect::<Vec<_>>();
        output_rows.sort();
        assert_eq!(
            output_rows,
            vec![
                (
                    r#"{"tenant":"acme"}"#.to_string(),
                    r#"{"tenant":"acme","value":1}"#.to_string(),
                ),
                (
                    r#"{"tenant":"acme"}"#.to_string(),
                    r#"{"tenant":"acme","value":3}"#.to_string(),
                ),
                (
                    r#"{"tenant":"beta"}"#.to_string(),
                    r#"{"tenant":"beta","value":2}"#.to_string(),
                ),
            ]
        );
        route_runtime.stop(RouteStop::Finish).await;
        owner_task
            .stop(TaskStopWait::Teardown {
                grace: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    #[nervix_primitives::test]
    async fn accepted_work_reingestor_filter_keeps_its_batch_and_acknowledgements() {
        let executor = single_worker_executor();
        let runtime = Runtime::with_environment(
            RuntimeEnvironment::transient(executor.clone()),
            RuntimeSettings::default(),
        )
        .assured("the test executor is valid");
        let domain = domain("accepted");
        install_unpaced_test_domain(&runtime, &domain);
        let clock = runtime
            .bind_domain_clock(&domain)
            .assured("the test domain is running");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let program = offloaded_route_program(&schema, "INHERIT ALL WHERE input.value > 0");
        let (acks, completed) = AckSet::root();
        let batch = accepted_large_value_batch(acks);
        let routing = DomainRoutingSnapshot::default();
        let reingestor = named("node");
        let policies = GeneralErrorPolicy::Log;
        let senders = HashMap::default();
        let mut events = runtime.subscribe_events();
        let mut reingestor_drop = ReingestorDrop::never_requested();
        let filtered = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuClass::Data,
            runtime.filter_reingestor_batch(
                ReingestorDispatchContext {
                    routing: &routing,
                    domain: &domain,
                    reingestor: &reingestor,
                    mode: AckMode::Attached,
                    general_error_policy: &policies,
                    parametrized_senders: &senders,
                    domain_clock: &clock,
                    execution_now: clock.snapshot().assured("the clock is running").now(),
                    remote_ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
                MessageErrorOperation::FilterWhere,
                batch,
                &HashMap::default(),
                &mut reingestor_drop,
            ),
        )
        .await;
        let ReingestorFilter::Kept(output) = filtered else {
            panic!("the reingestor retains its accepted input while the class is full");
        };
        assert_eq!(output.message_count(), 1025);
        assert_eq!(
            output
                .batch
                .value(0, "value")
                .assured("the value column is readable"),
            Some(RuntimeValue::I64(1))
        );
        assert_eq!(
            output
                .batch
                .value(1024, "value")
                .assured("last row is readable"),
            Some(RuntimeValue::I64(1025))
        );
        for acknowledgement in &output.acks {
            acknowledgement.ack_success();
        }
        assert_eq!(completed.wait().await, AckOutcome::Ack);
        assert_no_runtime_events(&mut events).await;
    }

    /// Waits until `waiting` jobs wait for a place on the data class of `executor`.
    async fn wait_until_data_jobs_wait(executor: &Executor, waiting: usize) {
        timeout(Duration::from_secs(10), async {
            while executor.snapshot().data_cpu.waiting < waiting {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the work reaches its wait for a data worker within its test deadline");
    }

    /// A drop that comes while a reingestor's input predicate waits for a data worker ends the
    /// wait: the predicate keeps nothing, and every message of its batch is released as done and
    /// counted once.
    #[nervix_primitives::test]
    async fn a_drop_ends_an_input_predicate_waiting_for_a_data_worker_and_releases_its_batch() {
        let executor = single_worker_executor();
        let runtime = Runtime::with_environment(
            RuntimeEnvironment::transient(executor.clone()),
            RuntimeSettings::default(),
        )
        .assured("the test executor is valid");
        let domain = domain("accepted");
        install_unpaced_test_domain(&runtime, &domain);
        let clock = runtime
            .bind_domain_clock(&domain)
            .assured("the test domain is running");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let program = offloaded_route_program(&schema, "INHERIT ALL WHERE input.value > 0");
        let (acks, completed) = AckSet::root();
        let batch = accepted_large_value_batch(acks);
        let routing = DomainRoutingSnapshot::default();
        let reingestor = named("node");
        let policies = GeneralErrorPolicy::Log;
        let senders = HashMap::default();
        let mut events = runtime.subscribe_events();
        let (signal, drops) = watch::channel(None);
        let (answer, _answers) = mpsc::channel(1);
        let mut reingestor_drop = ReingestorDrop::watching(drops);
        let filled = FilledCpuClass::fill(&executor, nervix_execution::CpuClass::Data).await;
        let remote_ack_timing = SharedRemoteAckTiming::default();
        let materialized_values = HashMap::default();
        let filtered = {
            let mut filtering = std::pin::pin!(runtime.filter_reingestor_batch(
                ReingestorDispatchContext {
                    routing: &routing,
                    domain: &domain,
                    reingestor: &reingestor,
                    mode: AckMode::Attached,
                    general_error_policy: &policies,
                    parametrized_senders: &senders,
                    domain_clock: &clock,
                    execution_now: clock.snapshot().assured("the clock is running").now(),
                    remote_ack_timing: &remote_ack_timing,
                },
                &program,
                MessageErrorOperation::FilterWhere,
                batch,
                &materialized_values,
                &mut reingestor_drop,
            ));
            let waited = timeout(Duration::from_secs(10), async {
                loop {
                    if futures_util::poll!(filtering.as_mut()).is_ready() {
                        return false;
                    }
                    // The filler's queued job and the predicate's.
                    if executor.snapshot().data_cpu.waiting >= 2 {
                        return true;
                    }
                    nervix_primitives::task::yield_now().await;
                }
            })
            .await
            .expect("the predicate reaches its wait for a data worker within its test deadline");
            assert!(
                waited,
                "the predicate waits for the data worker the filler holds"
            );

            signal.send_replace(Some(answer));
            timeout(Duration::from_secs(10), filtering)
                .await
                .expect("the drop ends the predicate's wait while the class stays full")
        };
        assert!(
            matches!(filtered, ReingestorFilter::Dropped),
            "a dropped predicate keeps nothing"
        );
        let mut expected = entity_drop::DiscardedWorkCounts::default();
        expected.add(DiscardedWorkKind::UnprocessedMessages, 1025);
        assert_eq!(
            reingestor_drop.released(),
            &expected,
            "every message of the waiting batch is released once"
        );
        assert_eq!(
            timeout(Duration::from_secs(10), completed.wait())
                .await
                .expect("the released batch resolves its source at once"),
            AckOutcome::Ack,
            "the source hears its messages done"
        );
        filled.release().await;
        assert_eq!(
            executor.snapshot().data_cpu.waiting,
            0,
            "the predicate gave up its place in line"
        );
        assert_no_runtime_events(&mut events).await;
    }

    #[nervix_primitives::test]
    async fn reingestor_parametrized_entrypoint_reuses_existing_branches() {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let root_relay = named("tenant_orders");
        let services = Arc::new(RelayBoundaryServices::new(
            RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1)),
            0,
            0,
            Vec::new(),
            None,
            RelayBranchPresences::single(Arc::new(BranchPresence::new())),
            nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
        ));
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &root_relay,
                Unit::SINGLE,
                services.clone(),
                RelayRetention::default(),
            )
            .expect("a whole relay schedules its single unit");
        let schema = test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::U32)]);
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(
                    ModelKind::Reingestor,
                    named::<ModelName>("tenant_partition"),
                ),
                Unit::SINGLE,
            ),
            root_relay: root_relay.clone(),
            parametrizer: None,
            branch_ttl: None,
            branch_max_branches: None,
            general_error_policy: GeneralErrorPolicy::Log,
            relays: [(
                root_relay.clone(),
                RelayProcessorRelayTemplate {
                    services: services.clone(),
                },
            )]
            .into_iter()
            .collect(),
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        let mut instances = BranchRegistry::new();
        let (branch_sender, _) = mpsc::channel(1);
        let route_task = IngestorRouteTask {
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            runtime_handle: runtime.clone(),
            domain: domain.clone(),
            ingestor: named("tenant_partition"),
            template: IngestorRouteTemplate {
                branch: template.clone(),
                ack_boundary: BranchAckBoundary::Reingestor(AckMode::Detached),
                flush_policy: RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
            },
            branch_sender,
            pending: HashMap::default(),
            quiesce: OutputBufferQuiesceGauge::new(runtime.node_quiesce_counters(
                &domain,
                NodeRef::new(
                    ModelKind::Reingestor,
                    named::<ModelName>("tenant_partition"),
                ),
            )),
        };

        let domain_clock = runtime
            .bind_domain_clock(&domain)
            .expect("the fixture installs a running unpaced clock");
        for round in 0..3 {
            let mut prepared = Vec::new();
            for index in 0..64 {
                let input = RelayRecordBatch::single(
                    schema.clone(),
                    string_branch_key("tenant", &format!("tenant-{index}")),
                    test_runtime_row([
                        (
                            "tenant".to_string(),
                            RuntimeValue::String(format!("tenant-{index}")),
                        ),
                        ("value".to_string(), RuntimeValue::U32(round * 64 + index)),
                    ]),
                    AckSet::empty(),
                )
                .expect("single-branch batch should build");
                prepared.extend(route_task.prepare_input(input).await);
            }
            BranchExecutionRuntime::dispatch_prepared_inputs(
                BranchExecutionDispatchContext {
                    runtime_handle: &runtime,
                    domain: &domain,
                    ingestor: &named("tenant_partition"),
                    template: &template,
                    domain_clock: &domain_clock,
                },
                &mut instances,
                prepared,
            )
            .await;

            assert_eq!(instances.states().len(), 64);
        }
        owner_task
            .stop(TaskStopWait::Teardown {
                grace: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    #[nervix_primitives::test]
    async fn reingestor_propagates_attached_ack_into_parametrized_entrypoint() {
        use futures_util::FutureExt as _;
        use nervix_models::{DomainClockState, DomainTimeRate};

        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let clock_lifecycle = DomainClockLifecycle::new(domain.clone());
        // Actual UTC stays before the mapping's origin, so scheduling cannot advance logical
        // time past a branch deadline while this test observes its output and acknowledgement.
        let set_logical_time = |elapsed| {
            clock_lifecycle.install_paced(
                0,
                DomainClockState::new(
                    Timestamp::from_unix_nanos(i64::MAX),
                    Timestamp::from_unix_nanos(0)
                        .checked_add(elapsed)
                        .expect("the fixture's logical times fit the timestamp range"),
                    DomainTimeRate::ONE,
                ),
            );
        };
        set_logical_time(Duration::ZERO);
        let domain_clock = clock_lifecycle
            .bind()
            .expect("the fixture installs its controlled domain clock");
        let relay = named("tenant_orders");
        let output_services = test_relay_boundary_services();
        let owner_task = runtime
            .spawn_relay_owner_task(
                &domain,
                &relay,
                Unit::SINGLE,
                output_services.clone(),
                RelayRetention::default(),
            )
            .expect("a whole relay schedules its single unit");
        let mut output_subscription = output_services.subscription_receiver();
        let schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ]);
        let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let (execution_shutdown, _) = watch::channel(false);
        runtime.install_domain_execution(
            &domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision: test_execution_revision(&domain, Vec::new()),
                start_version: 0,
                domain_clock: domain_clock.clone(),
                shutdown: execution_shutdown,
                routing: runtime.stage_domain_routing(
                    &domain,
                    DomainRoutingSnapshot {
                        relay_schemas: [
                            (named("orders"), schema.clone()),
                            (named("tenant_orders"), schema.clone()),
                        ]
                        .into_iter()
                        .collect(),
                        relay_parametrizations: [
                            (named("orders"), parametrization.clone()),
                            (relay.clone(), parametrization),
                        ]
                        .into_iter()
                        .collect(),
                        ..DomainRoutingSnapshot::default()
                    },
                ),

                parametrized_entrypoints: HashMap::default(),
                endpoint_routes: HashMap::default(),
                node_tasks: HashMap::default(),
                emitter_tasks: HashMap::default(),
                generator_tasks: HashMap::default(),
                reingestor_tasks: HashMap::default(),
                placement_tasks: HashMap::default(),
                relay_state_tasks: BTreeMap::default(),
                relay_owner_tasks: BTreeMap::default(),
                tasks: Vec::new(),
            },
        );
        let parametrized_runtime = IngestorRouteRuntime::new(
            runtime.clone(),
            domain.clone(),
            named("tenant_partition"),
            IngestorRouteTemplate {
                branch: BranchTemplate {
                    revision: ProcessorPlanRevision::new(),
                    owner: NodeUnitRef::new(
                        NodeRef::new(
                            ModelKind::Reingestor,
                            named::<ModelName>("tenant_partition"),
                        ),
                        Unit::SINGLE,
                    ),
                    root_relay: relay.clone(),
                    parametrizer: None,
                    branch_ttl: Some(Duration::from_secs(30)),
                    branch_max_branches: None,
                    general_error_policy: GeneralErrorPolicy::Log,
                    relays: [(
                        relay.clone(),
                        RelayProcessorRelayTemplate {
                            services: output_services.clone(),
                        },
                    )]
                    .into_iter()
                    .collect(),
                    processors: HashMap::default(),
                    wasm_state_reset: None,
                    partition_transition: None,
                },
                ack_boundary: BranchAckBoundary::Reingestor(AckMode::Attached),
                flush_policy: RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
            },
            Duration::from_secs(30),
        );
        assert_eq!(
            parametrized_runtime.sender().max_capacity(),
            STUPID_CHANNEL_CAPACITY_REMOVE_ME.get()
        );
        let mut parametrized_entrypoint_senders = HashMap::default();
        parametrized_entrypoint_senders.insert(relay, parametrized_runtime.sender());
        let plan = EntrypointTestDomain {
            relays: &["orders", "tenant_orders"],
            fields: &[
                ("tenant", ParseAsType::String),
                ("user_id", ParseAsType::U32),
            ],
            branch_fields: &[("tenant", ParseAsType::String)],
        }
        .plan_reingestor(
            &domain,
            CreateReingestor {
                labels: Default::default(),
                name: named("tenant_partition"),
                from: ProcessorInputs::single(named("orders")),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("tenant_orders")))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "500ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    })
                    .with_parametrization(parametrized_by("tenant_orders", &["tenant"])),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            },
        );
        let routing = runtime
            .domain_routing(&domain)
            .expect("the test domain routing is installed")
            .load_full();
        let input =
            ExecutionBuildDeps::from_routing(&domain, &routing, nervix_vm::VmSettings::default())
                .bind_reingestor_input(
                    &plan,
                    &plan.inputs[0],
                    nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                )
                .expect("the planned reingestor input binds");
        let (acme_acks, acme_completion) = AckSet::root();
        let (beta_acks, beta_completion) = AckSet::root();
        let mut acme_completion = Box::pin(acme_completion.wait());
        let mut beta_completion = Box::pin(beta_completion.wait());
        let output_counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(
                ModelKind::Reingestor,
                named::<ReingestorName>("tenant_partition"),
            ),
        );
        let general_error_policy = GeneralErrorPolicy::Log;
        let remote_ack_timing = SharedRemoteAckTiming::default();
        let mut context = ReingestorDispatchContext {
            routing: &routing,
            domain: &domain,
            reingestor: &input.reingestor,
            mode: AckMode::Attached,
            general_error_policy: &general_error_policy,
            parametrized_senders: &parametrized_entrypoint_senders,
            domain_clock: &domain_clock,
            execution_now: domain_clock
                .snapshot()
                .expect("the fixture's clock remains installed")
                .now(),
            remote_ack_timing: &remote_ack_timing,
        };
        let mut output_buffers =
            ReingestorOutputBuffers::new(input.routes.len(), output_counters.clone());
        let materialized_values = HashMap::default();
        let mut reingestor_drop = ReingestorDrop::never_requested();
        let input_batch = |tenant: &str, user_id, acks| {
            RelayRecordBatch::single(
                schema.clone(),
                None,
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String(tenant.to_string()),
                    ),
                    ("user_id".to_string(), RuntimeValue::U32(user_id)),
                ]),
                acks,
            )
            .expect("input batch should build")
        };
        let dispatched = timeout(
            Duration::from_secs(1),
            runtime.dispatch_reingestor_outputs(
                context,
                &input,
                &mut output_buffers,
                input_batch("acme", 42, acme_acks.attached()),
                &materialized_values,
                &mut reingestor_drop,
            ),
        )
        .await
        .expect("acme output should enter its branch buffer");
        assert_eq!(dispatched, ReingestorWorkEnd::Finished);
        acme_acks.ack_success();
        assert_eq!(output_counters.admitted_work(), 1);
        let acme_admitted_at = domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now();

        set_logical_time(Duration::from_millis(200));
        context.execution_now = domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now();
        let dispatched = timeout(
            Duration::from_secs(1),
            runtime.dispatch_reingestor_outputs(
                context,
                &input,
                &mut output_buffers,
                input_batch("beta", 7, beta_acks.attached()),
                &materialized_values,
                &mut reingestor_drop,
            ),
        )
        .await
        .expect("beta output should enter its branch buffer");
        assert_eq!(dispatched, ReingestorWorkEnd::Finished);
        beta_acks.ack_success();
        assert_eq!(output_counters.admitted_work(), 2);
        assert_eq!(output_buffers.deadlines().len(), 2);
        let beta_admitted_at = domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now();

        assert!(
            acme_completion.as_mut().now_or_never().is_none(),
            "attached acme ACK must remain pending with the buffered output"
        );
        assert!(
            beta_completion.as_mut().now_or_never().is_none(),
            "attached beta ACK must remain pending with the buffered output"
        );
        assert!(output_subscription.recv().now_or_never().is_none());

        set_logical_time(Duration::from_millis(500));
        let flushed = timeout(
            Duration::from_secs(1),
            runtime.flush_reingestor_outputs(
                context.output_flush(),
                &input.routes,
                &mut output_buffers,
                ReingestorOutputFlush::Due,
                &mut reingestor_drop,
            ),
        )
        .await
        .expect("the due-output pass should complete");
        assert_eq!(flushed, ReingestorWorkEnd::Finished);
        assert_eq!(
            output_buffers.deadlines().len(),
            1,
            "only acme is due; beta must stay in its own branch buffer"
        );
        let first_output_batch = timeout(Duration::from_secs(1), output_subscription.recv())
            .await
            .expect("first output subscription should receive")
            .expect("output subscription should stay open");
        assert_eq!(
            row_value(
                &first_output_batch
                    .runtime_row(0)
                    .expect("first output should contain an Arrow row"),
                "tenant",
            ),
            Some(RuntimeValue::String("acme".to_string()))
        );
        let acme_arrived_at = domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now();
        assert_eq!(
            acme_arrived_at.duration_since(acme_admitted_at),
            Some(Duration::from_millis(500)),
            "acme flushes one cadence after its own admission"
        );
        assert_eq!(
            timeout(Duration::from_secs(1), &mut acme_completion)
                .await
                .expect("acme ack completion should resolve after output dispatch"),
            AckOutcome::Ack
        );
        assert!(
            output_subscription.recv().now_or_never().is_none(),
            "beta branch must retain its independent flush deadline"
        );
        assert!(
            beta_completion.as_mut().now_or_never().is_none(),
            "beta ACK must remain pending until the beta branch flushes"
        );
        set_logical_time(Duration::from_millis(700));
        let flushed = timeout(
            Duration::from_secs(1),
            runtime.flush_reingestor_outputs(
                context.output_flush(),
                &input.routes,
                &mut output_buffers,
                ReingestorOutputFlush::Due,
                &mut reingestor_drop,
            ),
        )
        .await
        .expect("the due-output pass should complete");
        assert_eq!(flushed, ReingestorWorkEnd::Finished);
        assert!(output_buffers.deadlines().is_empty());
        let second_output_batch = timeout(Duration::from_secs(1), output_subscription.recv())
            .await
            .expect("second output subscription should receive")
            .expect("output subscription should stay open");
        assert_eq!(
            row_value(
                &second_output_batch
                    .runtime_row(0)
                    .expect("second output should contain an Arrow row"),
                "tenant",
            ),
            Some(RuntimeValue::String("beta".to_string()))
        );
        let beta_arrived_at = domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now();
        assert_eq!(
            beta_arrived_at.duration_since(beta_admitted_at),
            Some(Duration::from_millis(500)),
            "beta flushes one cadence after its own admission"
        );
        assert!(beta_arrived_at > acme_arrived_at);
        assert_eq!(
            timeout(Duration::from_secs(1), &mut beta_completion)
                .await
                .expect("beta ack completion should resolve after output dispatch"),
            AckOutcome::Ack
        );

        parametrized_runtime.stop(RouteStop::Finish).await;
        owner_task
            .stop(TaskStopWait::Teardown {
                grace: Duration::from_secs(1),
            })
            .await
            .expect("relay owner should stop");
    }

    /// A reingestor task whose one route buffers its output on a cadence that never comes due:
    /// logical time holds still, so only a force flush or a stop releases what it buffers.
    struct BufferingReingestor {
        runtime: Runtime,
        domain: DomainName,
        reingestor: ReingestorName,
        schema: Arc<CompiledSchema>,
        clock_lifecycle: DomainClockLifecycle,
        shutdown_tx: watch::Sender<bool>,
        broadcast: RelayBroadcast<RelayRecordBatch>,
        /// The route's entry point, as the task hands its output to it.
        output_tx: mpsc::Sender<EntrypointInput>,
        output_rx: mpsc::Receiver<EntrypointInput>,
        output_counters: Arc<NodeQuiesceCounters>,
        task: ReingestorTask,
    }

    /// How a [`BufferingReingestor`] runs: on which runtime, where its route's program runs, how
    /// its route flushes, and how many batches its route's entry point holds.
    struct BufferingReingestorSetup {
        runtime: Runtime,
        vm: nervix_vm::VmSettings,
        flush: FlushPolicy,
        entry_point_capacity: usize,
    }

    impl Default for BufferingReingestorSetup {
        fn default() -> Self {
            Self {
                runtime: Runtime::default(),
                vm: nervix_vm::VmSettings::default(),
                flush: FlushPolicy::Each {
                    interval: "10s".to_string(),
                    max_batch_size: "1MiB".to_string(),
                },
                entry_point_capacity: 4,
            }
        }
    }

    impl BufferingReingestor {
        fn start() -> Self {
            Self::start_with(BufferingReingestorSetup::default())
        }

        fn start_with(setup: BufferingReingestorSetup) -> Self {
            use nervix_models::{DomainClockState, DomainTimeRate};

            let BufferingReingestorSetup {
                runtime,
                vm,
                flush,
                entry_point_capacity,
            } = setup;
            let domain = domain("default");
            let input_relay = named::<RelayName>("orders");
            let output_relay = named::<RelayName>("tenant_orders");
            let reingestor = named::<ReingestorName>("tenant_partition");
            let schema = test_schema(&[
                ("tenant", ParseAsType::String),
                ("user_id", ParseAsType::U32),
            ]);
            // Actual UTC stays before the mapping's origin, so logical time holds still: the
            // route's 10s cadence never comes due.
            let clock_lifecycle = DomainClockLifecycle::new(domain.clone());
            clock_lifecycle.install_paced(
                0,
                DomainClockState::new(
                    Timestamp::from_unix_nanos(i64::MAX),
                    Timestamp::from_unix_nanos(0),
                    DomainTimeRate::ONE,
                ),
            );
            let (execution_shutdown, _) = watch::channel(false);
            runtime.install_domain_execution(
                &domain,
                DomainExecution {
                    mqtt_ingestor_clients: HashMap::default(),
                    revision: test_execution_revision(&domain, Vec::new()),
                    start_version: 0,
                    domain_clock: clock_lifecycle
                        .bind()
                        .expect("the fixture installs its controlled domain clock"),
                    shutdown: execution_shutdown,
                    routing: runtime.stage_domain_routing(
                        &domain,
                        DomainRoutingSnapshot {
                            relay_schemas: [
                                (input_relay.clone(), schema.clone()),
                                (output_relay.clone(), schema.clone()),
                            ]
                            .into_iter()
                            .collect(),
                            relay_parametrizations: [
                                (
                                    input_relay.clone(),
                                    ResolvedParametrization::unparametrized(),
                                ),
                                (
                                    output_relay.clone(),
                                    ResolvedParametrization::unparametrized(),
                                ),
                            ]
                            .into_iter()
                            .collect(),
                            ..DomainRoutingSnapshot::default()
                        },
                    ),

                    parametrized_entrypoints: HashMap::default(),
                    endpoint_routes: HashMap::default(),
                    node_tasks: HashMap::default(),
                    emitter_tasks: HashMap::default(),
                    generator_tasks: HashMap::default(),
                    reingestor_tasks: HashMap::default(),
                    placement_tasks: HashMap::default(),
                    relay_state_tasks: BTreeMap::default(),
                    relay_owner_tasks: BTreeMap::default(),
                    tasks: Vec::new(),
                },
            );
            let (shutdown_tx, _) = watch::channel(false);
            let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(4));
            let fan_in = RelayRuntimeFanIn::new(broadcast.new_receiver());
            let (output_tx, output_rx) = mpsc::channel(entry_point_capacity);
            let plan = EntrypointTestDomain {
                relays: &["orders", "tenant_orders"],
                fields: &[
                    ("tenant", ParseAsType::String),
                    ("user_id", ParseAsType::U32),
                ],
                branch_fields: &[],
            }
            .plan_reingestor(
                &domain,
                CreateReingestor {
                    labels: Default::default(),
                    name: reingestor.clone(),
                    from: ProcessorInputs::single(input_relay.clone()),
                    output_routes: with_inherit_all(ProcessorOutputs::single(output_relay.clone()))
                        .with_flush_policy(flush)
                        .with_parametrization(RouteParametrization::Unparametrized),
                    mode: AckMode::Attached,
                    filter_where: None,
                    materialized_state: Vec::new(),
                },
            );
            let routing = runtime
                .domain_routing(&domain)
                .expect("the test domain routing is installed")
                .load_full();
            let input = ExecutionBuildDeps::from_routing(&domain, &routing, vm)
                .bind_reingestor_input(
                    &plan,
                    &plan.inputs[0],
                    nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                )
                .expect("the planned reingestor input binds");
            let output_counters = runtime
                .node_quiesce_counters(&domain, NodeRef::new(ModelKind::Reingestor, &reingestor));
            let task = runtime.spawn_reingestor_task(
                &domain,
                &shutdown_tx,
                [(output_relay.clone(), output_tx.clone())]
                    .into_iter()
                    .collect(),
                input,
                fan_in,
            );
            Self {
                runtime,
                domain,
                reingestor,
                schema,
                clock_lifecycle,
                shutdown_tx,
                broadcast,
                output_tx,
                output_rx,
                output_counters,
                task,
            }
        }

        fn input_batch(&self, user_id: u32, acks: AckSet) -> RelayRecordBatch {
            RelayRecordBatch::single(
                self.schema.clone(),
                None,
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("user_id".to_string(), RuntimeValue::U32(user_id)),
                ]),
                acks,
            )
            .expect("input batch should build")
        }

        /// Delivers one input row for `user_id` and returns its acknowledgement's completion.
        async fn deliver(&self, user_id: u32) -> AckCompletion {
            let (acks, completion) = AckSet::root();
            self.broadcast
                .broadcast(self.input_batch(user_id, acks.attached()))
                .await
                .expect("input should broadcast");
            acks.ack_success();
            completion
        }

        /// Delivers one input batch with a row for each of `user_ids`, whose messages are shares
        /// of one source acknowledgement, and returns that acknowledgement's completion.
        async fn deliver_rows(&self, user_ids: &[u32]) -> AckCompletion {
            let (acks, completion) = AckSet::root();
            let mut shares = Vec::with_capacity(user_ids.len());
            acks.attached().split_into(user_ids.len(), &mut shares);
            let mut messages = Vec::with_capacity(user_ids.len());
            for (user_id, share) in user_ids.iter().zip(shares) {
                messages.push(RelayMessage {
                    key: None,
                    record: test_runtime_row([
                        (
                            "tenant".to_string(),
                            RuntimeValue::String("acme".to_string()),
                        ),
                        ("user_id".to_string(), RuntimeValue::U32(*user_id)),
                    ]),
                    acks: share,
                });
            }
            let batch = RelayRecordBatch::from_messages(self.schema.clone(), messages)
                .expect("the input rows match the fixture schema");
            self.broadcast
                .broadcast(batch)
                .await
                .expect("input should broadcast");
            acks.ack_success();
            completion
        }

        /// The reingestor, as the drop that destroys it names it.
        fn node(&self) -> NodeRef {
            NodeRef::new(ModelKind::Reingestor, &self.reingestor)
        }
    }

    /// A drop of a reingestor whose batch waits for a data worker on a full class is answered at
    /// once, while the class stays full: the drop ends the batch's wait and releases each of its
    /// messages as done once, and nothing of the batch reaches its route, even after the class
    /// frees.
    #[nervix_primitives::test]
    async fn a_drop_ends_a_batch_waiting_for_a_data_worker_and_releases_each_message_once() {
        let executor = single_worker_executor();
        let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
            runtime: Runtime::with_environment(
                RuntimeEnvironment::transient(executor.clone()),
                RuntimeSettings::default(),
            )
            .assured("the test executor is valid"),
            vm: offloaded_vm_settings(),
            flush: FlushPolicy::Immediate,
            ..BufferingReingestorSetup::default()
        });
        let filled = FilledCpuClass::fill(&executor, nervix_execution::CpuClass::Data).await;
        let completion = reingestor.deliver_rows(&[1, 2, 3]).await;
        // The filler's queued job and the route program's.
        wait_until_data_jobs_wait(&executor, 2).await;

        let released = timeout(
            Duration::from_secs(10),
            reingestor
                .runtime
                .discard_reingestor_tasks(&reingestor.domain, &reingestor.node(), 1),
        )
        .await
        .expect("the drop's coordinator returns within its test deadline");
        let mut expected = entity_drop::DiscardedWorkCounts::default();
        expected.add(DiscardedWorkKind::UnprocessedMessages, 3);
        assert_eq!(
            released, expected,
            "the task answers the drop with the waiting batch's three messages, each once, while \
             the class stays full"
        );
        assert_eq!(
            timeout(Duration::from_secs(10), completion.wait())
                .await
                .expect("the released batch resolves its source at once"),
            AckOutcome::Ack,
            "the source hears its messages done"
        );
        let BufferingReingestor {
            mut output_rx,
            task,
            ..
        } = reingestor;
        timeout(Duration::from_secs(10), task.into_task())
            .await
            .expect("the dropped task ends")
            .expect("the dropped task does not panic");
        filled.release().await;
        assert!(
            output_rx.try_recv().is_err(),
            "nothing of the dropped batch reaches its route"
        );
        assert_eq!(
            executor.snapshot().data_cpu.waiting,
            0,
            "the dropped batch gave up its place in line"
        );
    }

    /// A drop of a reingestor whose force flush waits for room in its route's full entry point is
    /// answered at once: the flush's batch is released as done and counted once, and the entry
    /// point receives nothing more.
    #[nervix_primitives::test]
    async fn a_drop_ends_a_flush_waiting_for_room_in_the_entry_point_and_releases_its_batch_once() {
        let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
            entry_point_capacity: 1,
            ..BufferingReingestorSetup::default()
        });
        // A batch nobody takes holds the entry point's one place.
        reingestor
            .output_tx
            .try_send(reingestor.input_batch(0, AckSet::empty()))
            .expect("the empty entry point takes one batch");
        let completion = reingestor.deliver(1).await;
        wait_until_one_output_is_buffered(&reingestor.clock_lifecycle, &reingestor.output_counters)
            .await;
        reingestor.runtime.force_flush_domain(&reingestor.domain);
        // The task stops waiting for its flush deadline to flush, and waits for room instead.
        timeout(Duration::from_secs(10), async {
            while reingestor.clock_lifecycle.notification_receivers() != 0 {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the force flush starts within its test deadline");

        let released = timeout(
            Duration::from_secs(10),
            reingestor
                .runtime
                .discard_reingestor_tasks(&reingestor.domain, &reingestor.node(), 1),
        )
        .await
        .expect("the drop's coordinator returns within its test deadline");
        let mut expected = entity_drop::DiscardedWorkCounts::default();
        expected.add(DiscardedWorkKind::UnprocessedMessages, 1);
        assert_eq!(
            released, expected,
            "the task answers the drop with the flushed message, once, while the entry point \
             stays full"
        );
        assert_eq!(
            timeout(Duration::from_secs(10), completion.wait())
                .await
                .expect("the released batch resolves its source at once"),
            AckOutcome::Ack,
            "the source hears its message done"
        );
        let BufferingReingestor {
            mut output_rx,
            task,
            ..
        } = reingestor;
        timeout(Duration::from_secs(10), task.into_task())
            .await
            .expect("the dropped task ends")
            .expect("the dropped task does not panic");
        let blocking = output_rx
            .try_recv()
            .expect("the batch that filled the entry point stays");
        assert_eq!(user_ids(&blocking), vec![RuntimeValue::U32(0)]);
        assert!(
            output_rx.try_recv().is_err(),
            "the dropped flush sends nothing"
        );
    }

    /// The user ids of `batch`, in row order.
    fn user_ids(batch: &RelayRecordBatch) -> Vec<RuntimeValue> {
        let mut ids = Vec::new();
        for index in 0..batch.record_batch().num_rows() {
            let row = batch
                .runtime_row(index)
                .expect("an output batch row is an Arrow row");
            ids.push(row_value(&row, "user_id").expect("every output row carries its user id"));
        }
        ids
    }

    #[nervix_primitives::test]
    async fn reingestor_force_and_shutdown_flush_buffered_routes() {
        use futures_util::FutureExt as _;

        let BufferingReingestor {
            runtime,
            domain,
            schema,
            clock_lifecycle,
            shutdown_tx,
            broadcast,
            mut output_rx,
            output_counters,
            task,
            ..
        } = BufferingReingestor::start();
        let input_batch = |user_id, acks| {
            RelayRecordBatch::single(
                schema.clone(),
                None,
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("user_id".to_string(), RuntimeValue::U32(user_id)),
                ]),
                acks,
            )
            .expect("input batch should build")
        };

        let (first_acks, first_completion) = AckSet::root();
        let mut first_completion = Box::pin(first_completion.wait());
        broadcast
            .broadcast(input_batch(1, first_acks.attached()))
            .await
            .expect("first input should broadcast");
        first_acks.ack_success();
        wait_until_one_output_is_buffered(&clock_lifecycle, &output_counters).await;
        assert!(
            output_rx.recv().now_or_never().is_none(),
            "long-cadence reingestor output must remain buffered"
        );
        assert!(
            first_completion.as_mut().now_or_never().is_none(),
            "force-flush input ACK must remain pending with buffered output"
        );

        runtime.force_flush_domain(&domain);
        let forced = timeout(Duration::from_secs(10), output_rx.recv())
            .await
            .expect("force flush should publish buffered output")
            .expect("reingestor output should remain open");
        let forced_row = forced
            .runtime_row(0)
            .expect("forced output should contain an Arrow row");
        assert_eq!(
            row_value(&forced_row, "tenant"),
            Some(RuntimeValue::String("acme".to_string()))
        );
        assert_eq!(
            row_value(&forced_row, "user_id"),
            Some(RuntimeValue::U32(1))
        );
        assert!(
            first_completion.as_mut().now_or_never().is_none(),
            "the input ACK must wait for the forced output's own acknowledgement"
        );
        forced.ack_success();
        assert_eq!(
            timeout(Duration::from_secs(10), &mut first_completion)
                .await
                .expect("force-flushed ACK should resolve"),
            AckOutcome::Ack
        );
        timeout(Duration::from_secs(10), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let pending = runtime
                    .inner
                    .force_flush_by_domain
                    .get(&domain)
                    .map(|force_flush| force_flush.pending())
                    .unwrap_or_default();
                if pending == 0 {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("force-flush generation should complete after output publication");
        assert_eq!(
            output_counters.admitted_work(),
            0,
            "the force flush must release everything the reingestor buffered"
        );
        assert_eq!(
            clock_lifecycle.notification_receivers(),
            0,
            "with nothing buffered the reingestor must wait for no flush deadline"
        );

        let (second_acks, second_completion) = AckSet::root();
        let mut second_completion = Box::pin(second_completion.wait());
        broadcast
            .broadcast(input_batch(2, second_acks.attached()))
            .await
            .expect("second input should broadcast");
        second_acks.ack_success();
        wait_until_one_output_is_buffered(&clock_lifecycle, &output_counters).await;
        assert!(
            output_rx.recv().now_or_never().is_none(),
            "shutdown output must remain buffered until the reingestor stops"
        );
        assert!(
            second_completion.as_mut().now_or_never().is_none(),
            "shutdown input ACK must remain pending while its output is buffered"
        );
        shutdown_tx
            .send(true)
            .expect("reingestor shutdown receiver should remain open");
        timeout(Duration::from_secs(10), task.into_task())
            .await
            .expect("reingestor should stop after draining input")
            .expect("reingestor task should not panic");
        let stopped = timeout(Duration::from_secs(10), output_rx.recv())
            .await
            .expect("shutdown should publish buffered output")
            .expect("reingestor output should remain open");
        let stopped_row = stopped
            .runtime_row(0)
            .expect("shutdown output should contain an Arrow row");
        assert_eq!(
            row_value(&stopped_row, "tenant"),
            Some(RuntimeValue::String("acme".to_string()))
        );
        assert_eq!(
            row_value(&stopped_row, "user_id"),
            Some(RuntimeValue::U32(2))
        );
        assert!(
            second_completion.as_mut().now_or_never().is_none(),
            "the input ACK must wait for the shutdown output's own acknowledgement"
        );
        stopped.ack_success();
        assert_eq!(
            timeout(Duration::from_secs(10), &mut second_completion)
                .await
                .expect("shutdown-flushed ACK should resolve"),
            AckOutcome::Ack
        );
        assert_eq!(
            output_counters.admitted_work(),
            0,
            "reingestor output gauge must be cleared when the task exits"
        );
    }

    /// Waits until the reingestor holds one admitted output batch and waits for that batch's flush
    /// deadline. Its loop waits on the logical clock only after a processed input entered an output
    /// buffer, so the clock's one waiter shows the reingestor finished producing that output, which
    /// a window of silence cannot show.
    async fn wait_until_one_output_is_buffered(
        clock: &DomainClockLifecycle,
        counters: &NodeQuiesceCounters,
    ) {
        timeout(Duration::from_secs(10), async {
            while clock.notification_receivers() != 1 {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the reingestor buffers its output and waits for that output's flush deadline");
        assert_eq!(
            counters.admitted_work(),
            1,
            "the reingestor must hold exactly the buffered output batch"
        );
    }

    /// A reingestor task stopped on its own, as a swap stops the reingestor it replaces, drains
    /// the input it already received and flushes everything its route buffered before it ends,
    /// while its domain keeps running.
    #[nervix_primitives::test]
    async fn a_reingestor_task_stopped_on_its_own_drains_its_input_and_flushes_its_output() {
        let reingestor = BufferingReingestor::start();
        let first = reingestor.deliver(1).await;
        wait_until_one_output_is_buffered(&reingestor.clock_lifecycle, &reingestor.output_counters)
            .await;
        let second = reingestor.deliver(2).await;

        let BufferingReingestor {
            shutdown_tx,
            mut output_rx,
            output_counters,
            task,
            ..
        } = reingestor;
        timeout(Duration::from_secs(10), task.stop())
            .await
            .expect("the task ends once it drained its input and flushed its output");

        assert!(
            !*shutdown_tx.borrow(),
            "the task stopped on its own, while its domain keeps running"
        );
        let mut delivered = Vec::new();
        while delivered.len() < 2 {
            let output = timeout(Duration::from_secs(10), output_rx.recv())
                .await
                .expect("the stop publishes every buffered and drained row")
                .expect("the route stays open");
            delivered.extend(user_ids(&output));
            output.ack_success();
        }
        assert_eq!(
            delivered,
            vec![RuntimeValue::U32(1), RuntimeValue::U32(2)],
            "the row it had buffered and the row it had received but not taken both leave, once"
        );
        for completion in [first, second] {
            assert_eq!(
                timeout(Duration::from_secs(10), completion.wait())
                    .await
                    .expect("each input acknowledges once its output is acknowledged"),
                AckOutcome::Ack
            );
        }
        assert_eq!(
            output_counters.admitted_work(),
            0,
            "nothing stays buffered once the task ended"
        );
    }

    /// A reingestor route whose relay has no parametrized entrypoint on this node fails the input that
    /// built its output, as one internal error naming the relay.
    #[nervix_primitives::test]
    async fn reingestor_output_without_an_entrypoint_fails_its_input_as_an_internal_error() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let input_relay = named::<RelayName>("orders");
        let output_relay = named::<RelayName>("tenant_orders");
        let schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ]);
        let (execution_shutdown, _) = watch::channel(false);
        runtime.install_domain_execution(
            &domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision: test_execution_revision(&domain, Vec::new()),
                start_version: 0,
                domain_clock: test_domain_clock(&domain),
                shutdown: execution_shutdown,
                routing: runtime.stage_domain_routing(
                    &domain,
                    DomainRoutingSnapshot {
                        relay_schemas: [
                            (input_relay.clone(), schema.clone()),
                            (output_relay.clone(), schema.clone()),
                        ]
                        .into_iter()
                        .collect(),
                        relay_parametrizations: [
                            (
                                input_relay.clone(),
                                ResolvedParametrization::unparametrized(),
                            ),
                            (
                                output_relay.clone(),
                                ResolvedParametrization::unparametrized(),
                            ),
                        ]
                        .into_iter()
                        .collect(),
                        ..DomainRoutingSnapshot::default()
                    },
                ),
                parametrized_entrypoints: HashMap::default(),
                endpoint_routes: HashMap::default(),
                node_tasks: HashMap::default(),
                emitter_tasks: HashMap::default(),
                generator_tasks: HashMap::default(),
                reingestor_tasks: HashMap::default(),
                placement_tasks: HashMap::default(),
                relay_state_tasks: BTreeMap::default(),
                relay_owner_tasks: BTreeMap::default(),
                tasks: Vec::new(),
            },
        );
        let (shutdown_tx, _) = watch::channel(false);
        let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let fan_in = RelayRuntimeFanIn::new(broadcast.new_receiver());
        let plan = EntrypointTestDomain {
            relays: &["orders", "tenant_orders"],
            fields: &[
                ("tenant", ParseAsType::String),
                ("user_id", ParseAsType::U32),
            ],
            branch_fields: &[],
        }
        .plan_reingestor(
            &domain,
            CreateReingestor {
                labels: Default::default(),
                name: named("tenant_partition"),
                from: ProcessorInputs::single(input_relay.clone()),
                output_routes: with_inherit_all(ProcessorOutputs::single(output_relay.clone()))
                    .with_flush_policy(FlushPolicy::Immediate)
                    .with_parametrization(RouteParametrization::Unparametrized),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            },
        );
        let routing = runtime
            .domain_routing(&domain)
            .expect("the test domain routing is installed")
            .load_full();
        let input =
            ExecutionBuildDeps::from_routing(&domain, &routing, nervix_vm::VmSettings::default())
                .bind_reingestor_input(
                    &plan,
                    &plan.inputs[0],
                    nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                )
                .expect("the planned reingestor input binds");
        let mut events = runtime.subscribe_events();
        // No parametrized entrypoint is installed for the route's relay on this node.
        let task =
            runtime.spawn_reingestor_task(&domain, &shutdown_tx, HashMap::default(), input, fan_in);
        let (acks, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            None,
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("user_id".to_string(), RuntimeValue::U32(1)),
            ]),
            acks.attached(),
        )
        .expect("input batch should build");
        broadcast
            .broadcast(batch)
            .await
            .expect("the input should broadcast");
        acks.ack_success();

        let RuntimeEvent::Error(message) = timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("the reingestor reports the failure within its test deadline")
            .expect("the runtime keeps publishing its events");
        let expected = "reingestor 'tenant_partition' internal error in domain 'default': relay \
                        'tenant_orders' has no parametrized entrypoint on this node";
        assert_eq!(message.message, expected);
        assert_eq!(
            timeout(Duration::from_secs(10), completion.wait())
                .await
                .expect("the failed input's acknowledgements resolve"),
            AckOutcome::NoAck(expected.to_string())
        );
        shutdown_tx
            .send(true)
            .expect("reingestor shutdown receiver should remain open");
        timeout(Duration::from_secs(10), task.into_task())
            .await
            .expect("reingestor should stop after its shutdown")
            .expect("reingestor task should not panic");
    }

    #[cfg(feature = "shuttle")]
    mod drop_shuttle {
        use super::*;

        /// The production reingestor task, its batch held behind a full data class, while its
        /// drop and the release of the class race the batch from its relay to its route.
        ///
        /// Whatever the order, the drop is answered, and each message of the batch is accounted
        /// for exactly once: it reaches the route, or the drop releases it as done and counts it,
        /// never both and never neither. So the source hears every message done, and the class
        /// keeps no job waiting for a worker.
        #[test]
        fn shuttle_a_drop_racing_a_batch_waiting_for_a_data_worker_accounts_for_each_message_once()
        {
            nervix_model_harness::shuttle::check_interleavings(|| {
                shuttle::future::block_on(async {
                    let executor = single_worker_executor();
                    let filled =
                        FilledCpuClass::fill(&executor, nervix_execution::CpuClass::Data).await;
                    let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
                        runtime: Runtime::with_environment(
                            RuntimeEnvironment::transient(executor.clone()),
                            RuntimeSettings::default(),
                        )
                        .assured("the test executor is valid"),
                        vm: offloaded_vm_settings(),
                        flush: FlushPolicy::Immediate,
                        ..BufferingReingestorSetup::default()
                    });
                    let completion = reingestor.deliver_rows(&[1, 2]).await;

                    // The drop's own signal, as its coordinator raises it, so no timer of the
                    // coordinator stands in for the task's answer.
                    let key = DomainNodeRef::new(reingestor.domain.clone(), reingestor.node());
                    let (_, signal) = reingestor
                        .runtime
                        .inner
                        .reingestor_discards
                        .remove(&key)
                        .assured("the started task subscribed to its reingestor's drop signal");
                    let (answer, mut answers) = mpsc::channel(1);
                    let dropping = nervix_primitives::task::spawn(async move {
                        signal.send_replace(Some(answer));
                        let released = answers
                            .recv()
                            .await
                            .assured("the dropped task answers before it ends");
                        drop(signal);
                        released
                    });
                    let releasing = nervix_primitives::task::spawn(filled.release());

                    let released = dropping.await.assured("the drop's requester ends");
                    releasing.await.assured("the full class is released");
                    let BufferingReingestor {
                        mut output_rx,
                        task,
                        ..
                    } = reingestor;
                    task.into_task()
                        .await
                        .assured("the dropped task ends without a panic");

                    let mut delivered: u64 = 0;
                    while let Ok(output) = output_rx.try_recv() {
                        delivered = delivered
                            .checked_add(output.message_count())
                            .assured("the fixture delivers two messages");
                        output.ack_success();
                    }
                    let undelivered = 2_u64
                        .checked_sub(delivered)
                        .assured("the route receives at most the two messages the fixture sent");
                    let mut expected = entity_drop::DiscardedWorkCounts::default();
                    expected.add(DiscardedWorkKind::UnprocessedMessages, undelivered);
                    assert_eq!(
                        released, expected,
                        "each message reaches the route or is released by the drop, once"
                    );
                    assert_eq!(
                        completion.wait().await,
                        AckOutcome::Ack,
                        "the source hears every message done"
                    );
                    assert_eq!(executor.snapshot().data_cpu.waiting, 0);
                });
            });
        }
    }
}
