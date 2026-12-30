//! Parametrization-boundary reingestor execution.
//!
//! Layer: data plane.
//! - **Owns.** Reingestor input evaluation, parametrization and route-local buffering.
//! - **Depends on.** Decision-layer reingestor plans, their bound programs, Arrow batches,
//!   materialized state and bound clocks.
//! - **Must not know.** Plexus parsing, placement selection or ingestor transport lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use indexmap::IndexMap;
use nervix_execution::{HeldBytes, HeldLine};
use nervix_models::{DiscardedWorkKind, HeldMemoryHolder};

use super::{
    filter_map::{FilterMapSettlement, execute_filter_map_plan, settle_filter_map_plan},
    processor_output::PendingOutputKeys,
    required_wait_queue::{RequiredWaitQueue, RequiredWaitResolution},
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
    /// Set once a stop's teardown or a node's save is about to record what the domain holds, so
    /// the task stops resuming parked `REQUIRED WAIT` batches before that list is read.
    teardown_begun: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl ReingestorTask {
    /// Stops this reingestor input and waits until its task has ended, with no limit of its own:
    /// the task drains the input it already received and flushes its output into its routes
    /// first.
    pub(super) async fn stop(self) {
        let Self { stop, task, .. } = self;
        stop.cancel();
        task.join_after_shutdown("reingestor").await;
    }

    /// Prevents the task from resuming any parked `REQUIRED WAIT` batch once a stop's teardown or
    /// a node's save is about to list what it cuts.
    pub(super) fn freeze_required_waits(&self) {
        self.teardown_begun.store(true, Ordering::Release);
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
            teardown_begun: Arc::new(AtomicBool::new(false)),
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
    /// The reingestor's executor, within its quiesce scope.
    executor: &'a Executor,
    handles: MaterializedDomainHandles<'a>,
    input: &'a BoundReingestorInput,
    wait_for_required_state: bool,
    reingestor: &'a ReingestorName,
    mode: AckMode,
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
    batches_by_output: Vec<Vec<ReingestorRouteBatch>>,
    /// For every row of the batch, the shares its route errors resolve, in the order of `errors`.
    error_shares: Vec<VecDeque<AckSet>>,
    errors: Vec<ReingestorRouteError>,
}

/// The positions in a task's input that this batch can share among its routes.
#[derive(Clone, Copy)]
struct ReingestorInputPositions<'a> {
    /// The first row's position, when the task needs to distinguish copies from several routes.
    first: Option<usize>,
    memory: &'a HeldLine,
}

impl ReingestorInputPositions<'_> {
    /// Reuses the row indices the route selected to carry their positions past the split.
    fn for_route(self, mut rows: Vec<usize>) -> Option<ReingestorMessagePositions> {
        let first = self.first?;
        for row in &mut rows {
            *row += first;
        }
        Some(ReingestorMessagePositions::new(rows, self.memory))
    }
}

/// The input positions of copies one or more routes still hold. The buffer line and node total
/// count the allocated row storage until the positions go with a hand-over or a drop.
struct ReingestorMessagePositions {
    rows: Vec<usize>,
    held: HeldBytes,
}

impl ReingestorMessagePositions {
    fn new(rows: Vec<usize>, memory: &HeldLine) -> Self {
        let held = memory.hold(Self::storage_bytes(rows.capacity()));
        Self { rows, held }
    }

    fn storage_bytes(capacity: usize) -> u64 {
        (capacity * std::mem::size_of::<usize>()).arch_into()
    }

    /// Moves the first set's allocation over whole. Further sets use the same growing allocation.
    fn append_to(mut self, combined: &mut Option<Self>) {
        let Some(existing) = combined else {
            *combined = Some(self);
            return;
        };
        existing.rows.append(&mut self.rows);
        existing
            .held
            .resize(Self::storage_bytes(existing.rows.capacity()));
    }

    fn count_distinct(mut self) -> u64 {
        self.rows.sort_unstable();
        self.rows.dedup();
        self.rows.len().arch_into()
    }
}

/// One route's output and the input positions its rows carry until it is handed on.
struct ReingestorRouteBatch {
    batch: RelayRecordBatch,
    positions: Option<ReingestorMessagePositions>,
}

/// Batches awaiting one hand-over, with the positions of every message they carry.
#[derive(Default)]
struct ReingestorPendingOutput {
    batches: Vec<RelayRecordBatch>,
    positions: Option<ReingestorMessagePositions>,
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
/// value into the cancellation every wait of `work` ends at. A wait the drop ends releases as done
/// what the work still holds, and the task answers what was released once its work has stopped.
pub(super) struct ReingestorDrop {
    work: NodeDrop,
    signal: watch::Receiver<Option<ReingestorDiscardAnswer>>,
    /// All discarded route copies this task needs to count by input message.
    released_positions: Option<ReingestorMessagePositions>,
    /// Requests the drop of `work` once the signal carries a drop, and ends with the task.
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
            work: NodeDrop::new(requested, DiscardedWorkKind::UnprocessedMessages),
            signal,
            released_positions: None,
            _forwarder: AbortOnDropHandle::new(forwarder),
        }
    }

    /// Releases every output share. When several routes can carry a message, the positions from
    /// all of them contribute to the same count in the answer.
    fn release_outputs(
        &mut self,
        batches: impl IntoIterator<Item = RelayRecordBatch>,
        positions: Option<ReingestorMessagePositions>,
    ) {
        if let Some(positions) = positions {
            for batch in batches {
                batch.ack_success();
            }
            positions.append_to(&mut self.released_positions);
        } else {
            for batch in batches {
                self.work.release_batch(batch);
            }
        }
    }

    /// Records the error share the drop just released and releases the remaining route errors.
    fn release_route_errors(
        &mut self,
        input: ReingestorInputPositions<'_>,
        released_row: usize,
        remaining: &[VecDeque<AckSet>],
    ) {
        let Some(first) = input.first else {
            self.work.count_released(1);
            self.work.release_shares(remaining.iter().flatten());
            return;
        };
        let mut positions = vec![first + released_row];
        for (row, shares) in remaining.iter().enumerate() {
            for share in shares {
                share.ack_success();
            }
            if !shares.is_empty() && row != released_row {
                positions.push(first + row);
            }
        }
        ReingestorMessagePositions::new(positions, input.memory)
            .append_to(&mut self.released_positions);
    }

    /// Releases as done everything a task still holds once the drop ended its work: what its relay
    /// delivered that it has not taken, and every batch its routes buffered.
    fn release_held_work<C: RelayInteractionCommand>(
        &mut self,
        interaction: &mut RelayInteraction<C>,
        output_buffers: &mut ReingestorOutputBuffers,
        required_wait: &mut RequiredWaitQueue,
    ) {
        self.work.release_held_input(interaction);
        required_wait.release_for_drop(&mut self.work);
        for key in output_buffers.keys() {
            let pending = output_buffers.take(&key);
            self.release_outputs(pending.batches, pending.positions);
        }
    }

    /// Answers the drop with everything the task released as done.
    async fn answer(mut self) {
        if let Some(positions) = self.released_positions.take() {
            self.work.count_released(positions.count_distinct());
        }
        // The forwarder cancels the token only once the signal carries the drop's answer channel.
        let answer = self
            .signal
            .borrow()
            .clone()
            .verified("the drop is requested only once its signal carries the answer channel");
        answer
            .send(self.work.take_released())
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
        self.work.released()
    }
}

#[derive(Clone, Copy)]
pub(super) struct ReingestorDispatchContext<'a> {
    /// The executor the reingestor's programs run through: the node's, within the reingestor's
    /// quiesce scope.
    pub(super) executor: &'a Executor,
    pub(super) routing: &'a DomainRoutingSnapshot,
    pub(super) domain: &'a DomainName,
    pub(super) reingestor: &'a ReingestorName,
    pub(super) mode: AckMode,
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
    parametrized_senders: &'a HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    domain_clock: &'a DomainClock,
}

#[derive(Clone, Copy)]
pub(super) enum ReingestorOutputFlush {
    Due,
    All,
}

struct ReingestorBranchOutputBuffer {
    pending: ReingestorPendingOutput,
    estimated_bytes: u64,
    flush_timer: BranchBufferTimer,
    /// What `pending` carries, in the node's line for route and collect buffers, until the buffer
    /// is taken or dropped.
    held: super::held_batches::HeldBatches,
}

impl ReingestorBranchOutputBuffer {
    fn new(held: &super::held_batches::HeldBatchLine) -> Self {
        Self {
            pending: ReingestorPendingOutput::default(),
            estimated_bytes: 0,
            flush_timer: BranchBufferTimer::default(),
            held: held.buffer(),
        }
    }

    fn enqueue(
        &mut self,
        output: ReingestorRouteBatch,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        self.flush_timer.arm_flush(policy, clock, snapshot)?;
        let deadline_reached = self.flush_timer.is_due(clock, snapshot)?;
        let ReingestorRouteBatch {
            mut batch,
            positions,
        } = output;
        let estimated_bytes = self
            .estimated_bytes
            .checked_add(batch.estimated_bytes())
            .assured("both counts estimate batches this reingestor already holds in memory");
        self.held.take(&mut batch);
        self.pending.batches.push(batch);
        if let Some(positions) = positions {
            positions.append_to(&mut self.pending.positions);
        }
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
    /// The node's line for route and collect buffers, resolved when the reingestor started.
    held: super::held_batches::HeldBatchLine,
    /// The same buffer line for the row positions the route holds beside its Arrow buffers.
    held_positions: HeldLine,
    /// The next input position, present only when several routes can copy each other's rows.
    next_position: Option<usize>,
}

impl ReingestorOutputBuffers {
    fn new(
        route_count: usize,
        quiesce_counters: Arc<NodeQuiesceCounters>,
        executor: &Executor,
    ) -> Self {
        Self {
            routes: std::iter::repeat_with(IndexMap::new)
                .take(route_count)
                .collect(),
            quiesce: OutputBufferQuiesceGauge::new(quiesce_counters),
            held: super::held_batches::HeldBatchLine::of(executor, HeldMemoryHolder::Buffers),
            held_positions: executor.held_memory().line(HeldMemoryHolder::Buffers),
            next_position: (route_count > 1).then_some(0),
        }
    }

    fn positions_for_input(&mut self, row_count: usize) -> ReingestorInputPositions<'_> {
        let first = self.next_position;
        if let Some(first) = first {
            self.next_position =
                Some(first.checked_add(row_count).assured(
                    "a reingestor task admits fewer than usize::MAX rows in its lifetime",
                ));
        }
        ReingestorInputPositions {
            first,
            memory: &self.held_positions,
        }
    }

    fn enqueue(
        &mut self,
        output_index: usize,
        output: ReingestorRouteBatch,
        policy: RuntimeFlushPolicy,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<(ReingestorOutputBufferKey, bool)> {
        let branch = output.batch.key.clone();
        let route = self
            .routes
            .get_mut(output_index)
            .verified("the output index came from this reingestor's route list");
        let should_flush = if let Some(buffer) = route.get_mut(&branch) {
            buffer.enqueue(output, policy, clock, snapshot)?
        } else {
            let mut buffer = ReingestorBranchOutputBuffer::new(&self.held);
            let should_flush = buffer.enqueue(output, policy, clock, snapshot)?;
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

    fn take(&mut self, key: &ReingestorOutputBufferKey) -> ReingestorPendingOutput {
        let pending = self
            .routes
            .get_mut(key.output_index)
            .verified("the buffer key came from this reingestor's route list")
            .shift_remove(&key.branch)
            .verified("buffer keys are collected from the same route map immediately before use")
            .pending;
        self.quiesce.remove_batches(pending.batches.len());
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
            executor,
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
                executor,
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
            &batch.acks,
            Some(&mut scope.shared),
        )
        .await
        .map_err(|error| PlannedGeneralFailure::new(error, batch.acks.clone()))?;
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
                        Report::new(PlannedGeneralError::InheritedReingestorParametrization),
                        batch.acks.clone(),
                    ));
                }
                BoundRouteParametrization::Unparametrized => PendingOutputKeys::Unparametrized,
                BoundRouteParametrization::Constructed(parametrization_program) => {
                    let input_batch = batch.batch.take(&success_input_rows).map_err(|error| {
                        PlannedGeneralFailure::new(
                            error.change_context(PlannedGeneralError::SelectParametrizationInputs),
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
                            evaluate_parametrization_program(
                                ProgramRun {
                                    executor,
                                    now: execution_now,
                                    ack_timing: remote_ack_timing,
                                },
                                parametrization_program,
                                &input_batch,
                                &output_batch,
                                &input_keys,
                                &scope.side_inputs,
                                None,
                            ),
                        )
                        .await
                        .map_err(|error| PlannedGeneralFailure::new(error, batch.acks.clone()))?;
                    let construction_error_count = errors.len();
                    for (output_row, (input_row, outcome)) in success_input_rows
                        .iter()
                        .copied()
                        .zip(&outcomes)
                        .enumerate()
                    {
                        let Err(error) = outcome else {
                            continue;
                        };
                        let record = batch.runtime_row(input_row).map_err(|cause| {
                            PlannedGeneralFailure::new(
                                cause.change_context(PlannedGeneralError::MaterializeErrorInput {
                                    operation: MessageErrorOperation::Parametrization,
                                    row: input_row,
                                }),
                                batch.acks.clone(),
                            )
                        })?;
                        errors.push(PendingProcessorOutputMessageError {
                            row: input_row,
                            key: batch.keys[input_row].clone(),
                            record,
                            error: error
                                .reingestor_message_error(parametrization_program, execution_now),
                            partial_output: finalized_partial_output(&output_batch, output_row),
                            materialized_state: scope.state_snapshot.clone(),
                        });
                    }
                    if construction_error_count != 0 && errors.len() != construction_error_count {
                        errors.sort_unstable_by_key(|error| error.row);
                    }
                    PendingOutputKeys::Parametrized(outcomes)
                }
            };
            pending_output_batches_by_key(
                output_index,
                &success_input_rows,
                keys,
                output_batch,
                metadata,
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
    /// the FILTER-MAP program and each route's parametrization program share it, so the whole
    /// batch observes one consistent view of its dependencies.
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
                reingestor_drop.work.release_batch(batch);
                return ReingestorWorkEnd::Dropped;
            }
        };
        let ReingestorRoutedBatch {
            output_relays,
            pending_batches,
            pending_errors,
            execution_now,
        } = routed;
        let input_positions = output_buffers.positions_for_input(batch.acks.len());
        let split = self.split_reingestor_shares(
            context,
            batch,
            output_relays.len(),
            pending_batches,
            pending_errors,
            input_positions,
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
                input_positions,
                reingestor_drop,
            )
            .await;
        if errors_end == ReingestorWorkEnd::Dropped {
            // The outputs the routes built were not buffered yet. Their releases share the same
            // input positions as the releases of the failed rows.
            for output in batches_by_output.into_iter().flatten() {
                reingestor_drop.release_outputs([output.batch], output.positions);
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
            let evaluated = {
                let evaluation = std::pin::pin!(self.evaluate_reingestor_output_events(
                    context,
                    &output.route,
                    output_index,
                    batch,
                    &mut scope,
                ));
                reingestor_drop.work.cut(evaluation).await
            };
            let Some(evaluated) = evaluated else {
                return ReingestorRouteEvaluation::Dropped;
            };
            let (batches, errors) = match evaluated {
                Ok(events) => events,
                Err(failure) => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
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
        input_positions: ReingestorInputPositions<'_>,
    ) -> Option<ReingestorSplitBatch> {
        let ReingestorDispatchContext {
            domain, reingestor, ..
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
        // What the routes made of the batch counts in the batch's branch until the reingestor
        // passes it on.
        let (acks, work) = acks.into_parts();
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

        let mut batches_by_output: Vec<Vec<ReingestorRouteBatch>> =
            std::iter::repeat_with(Vec::new).take(route_count).collect();
        for mut pending_batch in pending_batches {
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
                    batch_acks.iter(),
                    &Report::new(ProcessorOutputError::SelectedRowAcks),
                );
                return None;
            }
            let output_index = pending_batch.output_index;
            let rows = std::mem::take(&mut pending_batch.input_rows);
            let error_acks = batch_acks.clone();
            match pending_batch.into_relay_batch(RowAcks::new(batch_acks, work.clone())) {
                Ok(batch) => batches_by_output[output_index].push(ReingestorRouteBatch {
                    batch,
                    positions: input_positions.for_route(rows),
                }),
                Err(error) => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        error_acks.iter(),
                        &error,
                    );
                    return None;
                }
            }
        }
        // Every output took its shares, so what is left are the shares of the route errors.
        if let Some(work) = &work {
            for route_error in &pending_errors {
                for share in &mut ack_queues[route_error.error.row] {
                    share.hold(work.clone());
                }
            }
        }
        Some(ReingestorSplitBatch {
            batches_by_output,
            error_shares: ack_queues,
            errors: pending_errors,
        })
    }

    /// Offers the error of every row a route rejected to that route's arms, each with the share of
    /// the row `error_shares` keeps for it. A drop that ends an arm's wait ends here too: the
    /// shares of the errors not offered yet are released as done. Their input positions join the
    /// count with the outputs the other routes built from the same input.
    async fn handle_reingestor_route_errors(
        &self,
        context: ReingestorDispatchContext<'_>,
        errors: Vec<ReingestorRouteError>,
        error_shares: &mut [VecDeque<AckSet>],
        execution_now: Timestamp,
        input_positions: ReingestorInputPositions<'_>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorDispatchContext {
            executor,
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
            let row = error.row;
            let Some(acks) = error_shares[row].pop_front() else {
                continue;
            };
            if reingestor_drop.work.is_requested() {
                acks.ack_success();
                reingestor_drop.release_route_errors(input_positions, row, error_shares);
                return ReingestorWorkEnd::Dropped;
            }
            let outcome = self
                .handle_structured_message_error_until_dropped(
                    MessageErrorHandling {
                        executor,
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
                    reingestor_drop.work.requested(),
                )
                .await;
            if outcome == MessageErrorOutcome::Dropped {
                // The arm released its row's shares itself.
                reingestor_drop.release_route_errors(input_positions, row, error_shares);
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
        batches_by_output: Vec<Vec<ReingestorRouteBatch>>,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorDispatchContext {
            domain,
            reingestor,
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
                    batches_by_output
                        .iter()
                        .flatten()
                        .flat_map(|output| output.batch.acks.iter()),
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
                for output in batches {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        output.batch.acks.iter(),
                        &Report::new(RouteOutputError::MissingEntrypoint {
                            relay: relay.clone(),
                        }),
                    );
                }
                continue;
            }
            let policy = input.routes[output_index].flush_policy;
            let mut batches = batches.into_iter();
            while let Some(output) = batches.next() {
                let batch_acks = output.batch.acks.clone();
                let (key, should_flush) = match output_buffers.enqueue(
                    output_index,
                    output,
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
                    for output in batches.chain(outputs.flat_map(|(_, later)| later)) {
                        reingestor_drop.release_outputs([output.batch], output.positions);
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
        pending: ReingestorPendingOutput,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorOutputFlushContext {
            domain,
            reingestor,
            mode,
            parametrized_senders,
            ..
        } = context;
        let ReingestorPendingOutput { batches, positions } = pending;
        if batches.is_empty() {
            return ReingestorWorkEnd::Finished;
        }
        let mut forwarded = match RelayRecordBatch::concat_preserving(batches) {
            Ok(batch) => batch,
            Err(failure) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    failure.preserved.iter().flat_map(|batch| batch.acks.iter()),
                    &failure.error.change_context(RouteOutputError::Concatenate {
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
                forwarded.acks.iter(),
                &Report::new(RouteOutputError::MissingEntrypoint {
                    relay: output_relay.clone(),
                }),
            );
            return ReingestorWorkEnd::Finished;
        };
        // A reservation takes nothing from the batch, so a drop that ends its wait for room finds
        // the batch whole; a reserved place takes the batch at once.
        let reserved = {
            let reservation = std::pin::pin!(parametrized_sender.reserve());
            reingestor_drop.work.cut(reservation).await
        };
        let Some(reserved) = reserved else {
            reingestor_drop.release_outputs([forwarded], positions);
            return ReingestorWorkEnd::Dropped;
        };
        match reserved {
            Ok(place) => {
                forwarded.acks.pass_on();
                place.send(forwarded);
            }
            Err(_closed) => {
                if mode == AckMode::Detached {
                    for ack in &forwarded.acks {
                        ack.ack_success();
                    }
                    return ReingestorWorkEnd::Finished;
                }
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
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
                        let batches = pending.batches.into_iter();
                        acks.extend(batches.flat_map(|batch| batch.acks.into_rows()));
                    }
                    self.handle_internal_processor_error_for_acks(
                        context.domain,
                        ModelKind::Reingestor,
                        context.reingestor,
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
                        let acks = pending.batches.iter().flat_map(|batch| batch.acks.iter());
                        self.handle_internal_processor_error_for_acks(
                            context.domain,
                            ModelKind::Reingestor,
                            context.reingestor,
                            acks,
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
    /// for a worker, a data-path permit or memory, so a drop that ends the wait finds the batch
    /// whole and releases it as done.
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
            executor,
            domain,
            reingestor,
            execution_now,
            routing,
            remote_ack_timing,
            ..
        } = context;
        let run = ProgramRun {
            executor,
            now: execution_now,
            ack_timing: remote_ack_timing,
        };
        let execution = {
            let execution = std::pin::pin!(execute_filter_map_plan(
                run,
                operation,
                program,
                &batch,
                materialized_values
            ));
            reingestor_drop.work.cut(execution).await
        };
        let execution = match execution {
            Some(Ok(execution)) => execution,
            Some(Err(error)) => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    batch.acks.iter(),
                    &error,
                );
                return ReingestorFilter::Settled;
            }
            None => {
                reingestor_drop.work.release_batch(batch);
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
        self.handle_planned_message_errors_until_dropped(
            executor,
            routing,
            domain,
            NodeRef::new(ModelKind::Reingestor, reingestor),
            message_errors,
            &mut reingestor_drop.work,
        )
        .await;
        if reingestor_drop.work.is_requested() {
            // The rows the predicate kept are still the reingestor's.
            if let Some(kept) = kept {
                reingestor_drop.work.release_batch(kept);
            }
            return ReingestorFilter::Dropped;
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
        let quiesce_counters = self.node_quiesce_counters(
            domain,
            NodeRef::new(ModelKind::Reingestor, &input.reingestor),
        );
        let runtime = self.clone();
        let shutdown_rx = shutdown_tx.subscribe();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let teardown_begun = Arc::new(AtomicBool::new(false));
        let task_teardown_begun = teardown_begun.clone();
        let mut reingestor_drop =
            ReingestorDrop::watching(self.reingestor_discard_receiver(domain, &input.reingestor));
        let accepted_input =
            DomainNodeRef::node_in(domain.clone(), ModelKind::Reingestor, &input.reingestor);
        let force_flush = self.force_flush_participant(domain, quiesce_counters.clone());
        let unit_executor = self.unit_executor(&quiesce_counters);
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
            let routing_dropped = reingestor_drop.work.requested().clone();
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
                if reingestor_drop.work.is_requested() {
                    // The task took nothing yet: what its relay delivered to it is all it holds.
                    let mut receiver = receiver;
                    for batch in receiver.depart_releasing() {
                        reingestor_drop.work.release_batch(batch);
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
            let mut task_output_buffers = ReingestorOutputBuffers::new(
                input.routes.len(),
                quiesce_counters.clone(),
                &unit_executor,
            );
            let output_flush_context = ReingestorOutputFlushContext {
                domain: &task_domain,
                reingestor: &task_reingestor,
                mode: task_mode,
                parametrized_senders: &task_parametrized_senders,
                domain_clock: &domain_clock,
            };
            let interaction_input = match input.collect_policy {
                Some(policy) => RelayInteractionInput::collecting(
                    task_from_relay.clone(),
                    receiver,
                    policy,
                    domain_clock.clone(),
                    unit_executor
                        .held_memory()
                        .line(nervix_models::HeldMemoryHolder::Buffers),
                ),
                None => RelayInteractionInput::immediate(task_from_relay.clone(), receiver),
            }
            .outside_branches(task_mode);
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
            let mut domain_stopping = domain_clock.follow_stopping();
            let mut required_wait = RequiredWaitQueue::default();
            loop {
                nervix_primitives::task::consume_budget().await;
                let waiting_for_state = !required_wait.is_empty();
                let accepts_input = !waiting_for_state
                    || *domain_stopping.borrow_and_update() == DomainStopping::EveryNode;
                let output_deadlines = task_output_buffers.deadlines();
                let has_output_deadlines = !output_deadlines.is_empty();
                let work = nervix_primitives::select! {
                    biased;
                    () = reingestor_drop.work.requested().cancelled() => break,
                    () = required_wait.until_ready(), if waiting_for_state => {
                        let ended = runtime
                            .drain_ready_reingestor_required_wait(
                                ReingestorBatchRun {
                                    executor: &unit_executor,
                                    handles: MaterializedDomainHandles {
                                        routing: &mut routing,
                                        domain_clock: &domain_clock,
                                        domain: &task_domain,
                                    },
                                    input: &input,
                                    wait_for_required_state: true,
                                    reingestor: &task_reingestor,
                                    mode: task_mode,
                                    parametrized_senders: &task_parametrized_senders,
                                    remote_ack_timing: &remote_ack_timing,
                                    output_buffers: &mut task_output_buffers,
                                },
                                &mut required_wait,
                                &task_teardown_begun,
                                &accepted_input,
                                &mut reingestor_drop,
                            )
                            .await;
                        if ended == ReingestorWorkEnd::Dropped {
                            break;
                        }
                        continue;
                    }
                    changed = domain_stopping.changed(), if waiting_for_state => {
                        changed.assured(
                            "the reingestor's bound clock holds the sender that announces a stop",
                        );
                        continue;
                    }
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
                    work = interaction.next_with_input(RuntimeWake::never(), accepts_input) => work,
                };
                let work = match work {
                    Ok(work) => work,
                    Err(failure) => {
                        runtime.handle_internal_processor_error_for_acks(
                            &task_domain,
                            ModelKind::Reingestor,
                            &task_reingestor,
                            [&failure.acks],
                            &failure.error,
                        );
                        continue;
                    }
                };
                let (event, work) = work.into_parts();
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
                        let drained = if required_wait.is_empty() {
                            ReingestorWorkEnd::Finished
                        } else {
                            runtime
                                .drain_ready_reingestor_required_wait(
                                    ReingestorBatchRun {
                                        executor: &unit_executor,
                                        handles: MaterializedDomainHandles {
                                            routing: &mut routing,
                                            domain_clock: &domain_clock,
                                            domain: &task_domain,
                                        },
                                        input: &input,
                                        wait_for_required_state: true,
                                        reingestor: &task_reingestor,
                                        mode: task_mode,
                                        parametrized_senders: &task_parametrized_senders,
                                        remote_ack_timing: &remote_ack_timing,
                                        output_buffers: &mut task_output_buffers,
                                    },
                                    &mut required_wait,
                                    &task_teardown_begun,
                                    &accepted_input,
                                    &mut reingestor_drop,
                                )
                                .await
                        };
                        if drained == ReingestorWorkEnd::Dropped {
                            completion.complete();
                            break;
                        }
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
                                executor: &unit_executor,
                                handles: MaterializedDomainHandles {
                                    routing: &mut routing,
                                    domain_clock: &domain_clock,
                                    domain: &task_domain,
                                },
                                input: &input,
                                wait_for_required_state,
                                reingestor: &task_reingestor,
                                mode: task_mode,
                                parametrized_senders: &task_parametrized_senders,
                                remote_ack_timing: &remote_ack_timing,
                                output_buffers: &mut task_output_buffers,
                            },
                            batch,
                            work,
                            &mut required_wait,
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
            if !reingestor_drop.work.is_requested() {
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
            reingestor_drop.release_held_work(
                &mut interaction,
                &mut task_output_buffers,
                &mut required_wait,
            );
            reingestor_drop.answer().await;
        });
        ReingestorTask {
            stop,
            teardown_begun,
            task,
        }
    }

    /// Drains ready batches from the front of `required_wait` in strict FIFO order until the queue
    /// is empty, the front batch still lacks required state, a teardown begins, or the reingestor
    /// is dropped.
    async fn drain_ready_reingestor_required_wait(
        &self,
        run: ReingestorBatchRun<'_>,
        required_wait: &mut RequiredWaitQueue,
        teardown_begun: &AtomicBool,
        accepted_input: &DomainNodeRef,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorBatchRun {
            executor,
            handles,
            input,
            wait_for_required_state: _,
            reingestor,
            mode,
            parametrized_senders,
            remote_ack_timing,
            output_buffers,
        } = run;
        let MaterializedDomainHandles {
            routing,
            domain_clock,
            domain,
        } = handles;
        while !required_wait.is_empty() {
            nervix_primitives::task::consume_budget().await;
            if reingestor_drop.work.is_requested() {
                return ReingestorWorkEnd::Dropped;
            }
            if teardown_begun.load(Ordering::Acquire) {
                return ReingestorWorkEnd::Finished;
            }
            let resolution = {
                let resolve = std::pin::pin!(required_wait.resolve_front(
                    self,
                    MaterializedDomainHandles {
                        routing: &mut *routing,
                        domain_clock,
                        domain,
                    },
                    &input.materialized_state,
                ));
                reingestor_drop.work.cut(resolve).await
            };
            let Some(resolution) = resolution else {
                return ReingestorWorkEnd::Dropped;
            };
            match resolution {
                RequiredWaitResolution::Ready {
                    input_relay: _,
                    batch,
                    values,
                    execution_now,
                    work: _work,
                } => {
                    let dispatch = self.dispatch_reingestor_outputs(
                        ReingestorDispatchContext {
                            executor,
                            routing: routing.load(),
                            domain,
                            reingestor,
                            mode,
                            parametrized_senders,
                            domain_clock,
                            execution_now,
                            remote_ack_timing,
                        },
                        input,
                        output_buffers,
                        batch,
                        &values,
                        reingestor_drop,
                    );
                    let ended = self
                        .inner
                        .fault_injection
                        .run_accepted_processor_input(accepted_input, dispatch)
                        .await;
                    if ended == ReingestorWorkEnd::Dropped {
                        return ReingestorWorkEnd::Dropped;
                    }
                }
                RequiredWaitResolution::Failed { error, error_acks } => {
                    self.handle_internal_processor_error_for_acks(
                        domain,
                        ModelKind::Reingestor,
                        reingestor,
                        error_acks.iter(),
                        &error,
                    );
                }
                RequiredWaitResolution::Finished => {}
                RequiredWaitResolution::Waiting | RequiredWaitResolution::Empty => break,
            }
        }
        ReingestorWorkEnd::Finished
    }

    /// Runs one batch the task's relay delivered: resolves the materialized state its routes read
    /// (or parks the batch in `required_wait` in arrival order), then dispatches it through every
    /// route. Every wait of the batch ends at the drop, which releases as done what the batch still
    /// holds.
    async fn run_reingestor_batch(
        &self,
        run: ReingestorBatchRun<'_>,
        batch: RelayRecordBatch,
        work: Option<NodeQuiesceWorkGuard>,
        required_wait: &mut RequiredWaitQueue,
        reingestor_drop: &mut ReingestorDrop,
    ) -> ReingestorWorkEnd {
        let ReingestorBatchRun {
            executor,
            handles,
            input,
            wait_for_required_state,
            reingestor,
            mode,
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
        let resolution = {
            let resolve = std::pin::pin!(required_wait.resolve_arrived(
                self,
                MaterializedDomainHandles {
                    routing: &mut *routing,
                    domain_clock,
                    domain,
                },
                input.relay.clone(),
                &input.materialized_state,
                batch,
                wait_for_required_state,
                work,
            ));
            reingestor_drop.work.cut(resolve).await
        };
        let Some(resolution) = resolution else {
            reingestor_drop.work.release_shares(&dependency_error_acks);
            return ReingestorWorkEnd::Dropped;
        };
        let (batch, materialized_values, execution_now, _work) = match resolution {
            RequiredWaitResolution::Ready {
                input_relay: _,
                batch,
                values,
                execution_now,
                work,
            } => (batch, values, execution_now, work),
            RequiredWaitResolution::Failed { error, error_acks } => {
                self.handle_internal_processor_error_for_acks(
                    domain,
                    ModelKind::Reingestor,
                    reingestor,
                    error_acks.iter(),
                    &error,
                );
                return ReingestorWorkEnd::Finished;
            }
            RequiredWaitResolution::Waiting
            | RequiredWaitResolution::Finished
            | RequiredWaitResolution::Empty => return ReingestorWorkEnd::Finished,
        };
        self.dispatch_reingestor_outputs(
            ReingestorDispatchContext {
                executor,
                routing: routing.load(),
                domain,
                reingestor,
                mode,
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

    /// Asks every running task of `reingestor` in `domain` to destroy itself, waits for each to
    /// end as `wait` asks, and answers what they released as done. A task that ended before the
    /// drop answers nothing.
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
        tasks: Vec<ReingestorTask>,
        wait: TaskStopWait,
    ) -> entity_drop::DiscardedWorkCounts {
        let mut released = entity_drop::DiscardedWorkCounts::default();
        let key = DomainNodeRef::new(domain.clone(), reingestor.clone());
        let signal = self.inner.reingestor_discards.remove(&key);
        // Each task answers once, before it ends, so a channel with a place for every task never
        // holds one back.
        let mut answers = match (signal, std::num::NonZeroUsize::new(tasks.len())) {
            (Some((_, signal)), Some(capacity)) => {
                let (answer, answers) = mpsc::channel(capacity.get());
                signal.send_replace(Some(answer));
                Some(answers)
            }
            (None, _) | (_, None) => None,
        };
        // A task that ended before the drop never answers it, so the drop waits for every task to
        // end rather than for a count of answers, and then reads what the tasks answered.
        for task in tasks {
            nervix_primitives::task::consume_budget().await;
            let mut task = task.into_task();
            let ended = wait
                .wait(&mut task, |waited| {
                    warn!(
                        domain = domain.as_str(),
                        reingestor = reingestor.identifier.as_str(),
                        waited = %humantime::format_duration(waited),
                        "dropped reingestor task is still ending; waiting for it"
                    );
                })
                .await;
            match ended {
                TaskStopOutcome::Finished(_) => {}
                TaskStopOutcome::Enforced => {
                    task.abort();
                    task.join_after_shutdown("dropped reingestor").await;
                }
                TaskStopOutcome::LimitPassed => {
                    warn!(
                        domain = domain.as_str(),
                        reingestor = reingestor.identifier.as_str(),
                        "dropped reingestor task was still ending when the limit of its stop \
                         passed; ending it"
                    );
                    task.abort();
                    task.join_after_shutdown("dropped reingestor").await;
                }
            }
        }
        let Some(answers) = answers.as_mut() else {
            return released;
        };
        while let Ok(task_released) = answers.try_recv() {
            released.merge(task_released);
        }
        released
    }
}

/// Where a reingestor task a drop destroys answers what it released as done.
pub(super) type ReingestorDiscardAnswer = mpsc::Sender<entity_drop::DiscardedWorkCounts>;

#[cfg(test)]
#[path = "reingestor_tests.rs"]
mod tests;
