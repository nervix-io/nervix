//! What a processor branch task answers while one of its events runs.
//!
//! Layer: data plane.
//! - **Owns.** The commands a branch task answers beside the event it is running — an inspection,
//!   from what the branch held as the event began, a checkpoint its processor needs no live state
//!   for, and a handoff at rest, which it declines — the commands and the statement's change it
//!   keeps for the event's end, the drop that ends the event where it waits, the end of the branch's
//!   deliveries once its lifetime ended, the branch's question about its next batch beside the
//!   event, and taking the branch's one processor out for each event and back.
//! - **Depends on.** The branch task's command channel and intake, the branch's runtime and the
//!   held-rows view of its processor.
//! - **Must not know.** What an event does, a processor's live state or the unit that sends the
//!   commands.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use nervix_execution::HeldBytes;
use nervix_primitives::{publication::ArcSwapOption, sync::StdArc};

use super::{
    processor_branch_task::{
        BranchIntake, ProcessorBranchCommand, ProcessorBranchRunIdentity, ProcessorBranchStopMode,
        ProcessorRuntimeContext,
    },
    state_change::branch::BranchStateChange,
    *,
};

/// How many commands a branch task keeps for the end of the event it runs: a checkpoint, a stop and
/// the end of the command channel. The unit asks a branch for one checkpoint at a time and waits for
/// its answer, and stops it once, so the queue never fills; a full queue would only leave further
/// commands in the channel until the event ends.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a processor unit keeps one checkpoint outstanding per branch and stops a branch \
                  once, so a branch keeps at most a checkpoint, a stop and its channel's end"
    )
)]
const DEFERRED_COMMAND_CAPACITY: usize = 3;

/// Which checkpoints a branch answers from what it has already published, without its live state,
/// so it answers them at once while one of its events runs.
#[derive(Debug, Clone, Copy)]
pub(super) struct CheckpointsWithoutLiveState {
    backup_cut: bool,
    ownership_handoff: bool,
}

impl CheckpointsWithoutLiveState {
    pub(super) fn of(kind: nervix_models::ModelKind) -> Self {
        use nervix_models::ModelKind;
        match kind {
            // These publish nothing for a checkpoint of either purpose.
            ModelKind::Junction | ModelKind::Correlator => Self {
                backup_cut: true,
                ownership_handoff: true,
            },
            // An archive leaves out the rows a reorderer holds, so a backup's cut needs nothing of
            // them. A handoff publishes that the branch holds nothing more, which has to follow
            // everything the running event publishes.
            ModelKind::Reorderer => Self {
                backup_cut: true,
                ownership_handoff: false,
            },
            // An inferencer can emit a result before publishing the updated carried state.
            // A backup cut must wait for that event to finish so it saves the state that
            // produced the result. A handoff likewise waits for live state.
            ModelKind::Inferencer => Self {
                backup_cut: false,
                ownership_handoff: false,
            },
            // A WASM guest saves after every callback, so the newest save holds what each finished
            // callback did.
            ModelKind::WasmProcessor => Self {
                backup_cut: true,
                ownership_handoff: false,
            },
            // A deduplicator's keyspace and a window's rows are published from the live state, which
            // holds part of an event while one runs.
            _ => Self {
                backup_cut: false,
                ownership_handoff: false,
            },
        }
    }

    fn answer(self, purpose: ProcessorCheckpointPurpose) -> bool {
        match purpose {
            ProcessorCheckpointPurpose::BackupCut => self.backup_cut,
            ProcessorCheckpointPurpose::OwnershipHandoff => self.ownership_handoff,
        }
    }
}

/// What a branch task answers its commands with while one event runs: what it held, and the events
/// it had handled, as the event began.
pub(super) struct EventBoundary {
    pub(super) incarnation: u64,
    pub(super) events: HandledEvents,
    pub(super) held: HeldRowsView,
    pub(super) checkpoints: CheckpointsWithoutLiveState,
}

/// A command a branch task took while an event ran and takes up once the event ends.
pub(super) enum DeferredCommand {
    Checkpoint {
        purpose: ProcessorCheckpointPurpose,
        response: oneshot::Sender<OwnershipHandoffResult<()>>,
    },
    Stop(ProcessorBranchStopMode),
    /// The command channel closed, so the branch detaches once the event ends.
    Closed,
}

/// The commands a branch task keeps for the end of its event, in the order they arrived, and beside
/// them the one change of the branch's state a statement waits for.
pub(super) struct DeferredCommands {
    queue: VecDeque<DeferredCommand>,
    /// The change the branch applies once it has taken up every command above. The unit hands its
    /// branches the changes of one statement's page at a time, and the page waits for each or
    /// withdraws it, so a change that arrives while one is kept replaces a withdrawn one.
    change: Option<Box<BranchStateChange>>,
    /// Whether the command channel closed, which leaves nothing more to take from it.
    closed: bool,
    /// Ends the branch's deliveries, wherever one of them waits.
    deliveries: CancellationToken,
    /// Whether the branch can owe a result, which it sends before an eviction ends its deliveries.
    owed: OwedResults,
}

impl DeferredCommands {
    /// Keeps the commands of a branch that has only just started and whose deliveries end with
    /// `deliveries`.
    pub(super) fn new(deliveries: CancellationToken) -> Self {
        Self {
            queue: VecDeque::new(),
            change: None,
            closed: false,
            deliveries,
            owed: OwedResults::of_a_new_branch(),
        }
    }

    /// Keeps `command` for the end of the event.
    pub(super) fn keep(&mut self, command: DeferredCommand) {
        self.queue.push_back(command);
    }

    /// Keeps the stop in `mode` for the end of the event. A stop that ends the branch's lifetime
    /// also ends its deliveries, so an event that waits at a relay holds nothing up. Only an
    /// eviction waits for the event if the branch can owe a result, which the event may be sending.
    fn keep_stop(&mut self, mode: ProcessorBranchStopMode) {
        let ends_deliveries = match &mode {
            ProcessorBranchStopMode::Evict => self.owed == OwedResults::Nothing,
            ProcessorBranchStopMode::Forget => true,
            ProcessorBranchStopMode::Detach
            | ProcessorBranchStopMode::Handoff(_)
            | ProcessorBranchStopMode::Reset(_)
            | ProcessorBranchStopMode::Discard(_) => false,
        };
        if ends_deliveries {
            self.deliveries.cancel();
        }
        self.keep(DeferredCommand::Stop(mode));
    }

    /// Keeps a statement's change of the branch's state for the end of the event.
    pub(super) fn keep_change(&mut self, change: Box<BranchStateChange>) {
        self.change = Some(change);
    }

    /// The command kept longest, which the branch takes up before any other.
    pub(super) fn next(&mut self) -> Option<DeferredCommand> {
        self.queue.pop_front()
    }

    /// The change kept beside the commands, which the branch applies once it has taken up each of
    /// them. A branch that stops instead drops the change, which tells the statement so.
    pub(super) fn take_change(&mut self) -> Option<Box<BranchStateChange>> {
        self.change.take()
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty() && self.change.is_none()
    }

    fn takes_commands(&self) -> bool {
        !self.closed && self.queue.len() < DEFERRED_COMMAND_CAPACITY
    }

    fn close(&mut self) {
        self.closed = true;
        self.queue.push_back(DeferredCommand::Closed);
    }
}

/// How one event of a branch task ended.
pub(super) enum EventEnd<T> {
    /// The event ran to its end.
    Finished(T),
    /// The drop that destroys the processor arrived, and the event was thrown away where it
    /// waited.
    Dropped(oneshot::Sender<entity_drop::DiscardedWorkCounts>),
}

/// Runs `event` to its end while answering the branch's commands beside it.
///
/// An inspection is answered at once from what the branch held as the event began, and a
/// checkpoint its processor needs no live state for is answered at once. A handoff at rest is
/// declined at once, because the branch is at work. Every other checkpoint, every other stop and the
/// end of the channel are kept for the event's end, in the order they arrived: a planned stop still
/// lets the event finish the work in hand. The drop that destroys the processor waits for nothing:
/// the event is dropped where it waits, and what it was doing is thrown away.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch answers its commands beside every event it runs"
    )
)]
pub(super) async fn run_beside_commands<F: Future>(
    mut event: Pin<&mut F>,
    commands: &mut mpsc::Receiver<ProcessorBranchCommand>,
    boundary: &EventBoundary,
    deferred: &mut DeferredCommands,
) -> EventEnd<F::Output> {
    // Each step polls the event once, and the commands only while the event waits: an event that
    // ends on its first poll takes no command, and a waiting event is polled once each time it is
    // woken, as it would be if it were awaited alone.
    let mut step = std::future::poll_fn(|context| {
        step_beside_commands(event.as_mut(), commands, deferred, context)
    })
    .await;
    loop {
        let command = match step {
            EventStep::Finished(output) => return EventEnd::Finished(output),
            EventStep::Command(command) => command,
        };
        nervix_primitives::task::consume_budget().await;
        match command {
            Some(ProcessorBranchCommand::Inspect { response }) => answer_branch_state(
                response,
                boundary.incarnation,
                boundary.events,
                boundary.held.clone(),
            ),
            Some(ProcessorBranchCommand::Checkpoint { purpose, response }) => {
                if boundary.checkpoints.answer(purpose) {
                    response
                        .send(Ok(()))
                        .means_peer_left("processor branch checkpoint requester");
                } else {
                    deferred.keep(DeferredCommand::Checkpoint { purpose, response });
                }
            }
            // The branch runs this event, so it is not at rest: dropping the answer declines.
            Some(ProcessorBranchCommand::HandOffAtRest(declined)) => drop(declined),
            Some(ProcessorBranchCommand::ChangeState(change)) => deferred.keep_change(change),
            Some(ProcessorBranchCommand::Stop(ProcessorBranchStopMode::Discard(response))) => {
                return EventEnd::Dropped(response);
            }
            Some(ProcessorBranchCommand::Stop(mode)) => deferred.keep_stop(mode),
            None => deferred.close(),
        }
        step = std::future::poll_fn(|context| {
            step_beside_commands(event.as_mut(), commands, deferred, context)
        })
        .await;
    }
}

/// What one step of an event beside the branch's commands came to.
enum EventStep<T> {
    /// The event ran to its end.
    Finished(T),
    /// The event waits, and the branch took this from its command channel: a command, or the
    /// channel's end.
    Command(Option<ProcessorBranchCommand>),
}

/// Polls `event` once and, while it waits and the branch takes commands, the command channel: the
/// event comes first, so a command never holds up an event that can go on.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "polls the one event its branch task hands it: a batch, tick, retry, flush or \
                  checkpoint of the branch's own processor"
    )
)]
fn step_beside_commands<F: Future>(
    event: Pin<&mut F>,
    commands: &mut mpsc::Receiver<ProcessorBranchCommand>,
    deferred: &DeferredCommands,
    context: &mut Context<'_>,
) -> Poll<EventStep<F::Output>> {
    if let Poll::Ready(output) = event.poll(context) {
        return Poll::Ready(EventStep::Finished(output));
    }
    if !deferred.takes_commands() {
        return Poll::Pending;
    }
    commands.poll_recv(context).map(EventStep::Command)
}

/// Runs one event of a branch task beside the branch's commands, and evaluates to the event's output,
/// or to `None` once the drop that destroys the processor threw the event away. The branch counts
/// the event among those it handled. While the event runs, `$intake` asks about the branch's next
/// batch.
///
/// `$event` builds the event's future over `$node`: the branch's one processor, or `None` when the
/// branch holds none, which [`BranchCommands::take_processor`] takes out of the branch for the event
/// and [`BranchCommands::put_back`] returns once the future is gone, also when a drop threw it away.
/// The future is built where it is pinned, so driving it beside the commands moves it no more than
/// awaiting it would. A function that took the future, or a closure building it, would move it into
/// the function's own future, once more for every layer, on every event.
macro_rules! beside_commands {
    (
        $commands:ident,
        $intake:ident,
        $branch:ident,
        $events:ident,
        $now:expr,
        |$node:ident| $event:expr
    ) => {{
        let mut taken = $commands.take_processor(&mut $branch);
        let now = $now;
        let boundary = $commands.begin(taken.as_mut(), &mut $events, now);
        let output = {
            let $node = taken.as_mut();
            $commands
                .beside(::std::pin::pin!($event), &boundary, &mut $intake)
                .await
        };
        $commands.put_back(&mut $branch, taken, now);
        output
    }};
}
pub(super) use beside_commands;

/// The commands of one processor branch task: those it takes between its events, and those it
/// answers beside each event it runs or keeps for the event's end.
pub(super) struct BranchCommands {
    receiver: mpsc::Receiver<ProcessorBranchCommand>,
    deferred: DeferredCommands,
    /// The drop that threw the last event away, which ends the branch on the loop's next turn.
    dropped: Option<oneshot::Sender<entity_drop::DiscardedWorkCounts>>,
    checkpoints: CheckpointsWithoutLiveState,
    runtime: Runtime,
    domain: DomainName,
    processor: ModelName,
    incarnation: u64,
    state_memory: Option<PendingStateMemory>,
}

/// The current waiting rows, read by a scrape from the end of the last event. The branch owns
/// the only mutable guard for its pending vectors and publishes through a retained pointer.
struct PendingStateMemory {
    view: StdArc<ArcSwapOption<PendingStateView>>,
    private: HeldBytes,
    _observation: super::state_memory::ObserveStateMemory,
}

struct PendingStateView {
    revision: ProcessorPlanRevision,
    rows: HeldRowsView,
}

impl PendingStateMemory {
    fn new(runtime: &Runtime, node: DomainNodeRef) -> Self {
        let view = StdArc::new(ArcSwapOption::<PendingStateView>::empty());
        let read = view.clone();
        let observation = runtime
            .inner
            .state_memory
            .observe(Some(node), move |memory| {
                if let Some(view) = read.load_full() {
                    view.rows.measure_memory(memory);
                }
            });
        Self {
            view,
            private: super::state_memory::line(runtime.executor()).hold(0),
            _observation: observation,
        }
    }

    fn record(&mut self, node: &mut RelayProcessorNode, now: Timestamp) {
        let rows = node.held_rows_view(now);
        self.private.resize(rows.pending_bytes());
        if rows.has_rows() || rows.pending_bytes() != 0 {
            self.view.store(Some(StdArc::new(PendingStateView {
                revision: node.applied_revision.clone(),
                rows,
            })));
        } else if self.view.load().is_some() {
            self.view.store(None);
        }
    }

    fn cached(&self, revision: &ProcessorPlanRevision, now: Timestamp) -> Option<HeldRowsView> {
        let view = self.view.load();
        match view.as_ref() {
            Some(view) if view.revision.is_same_as(revision) => Some(view.rows.observed_at(now)),
            _ => None,
        }
    }
}

/// How a branch stops: the mode it ends in, and for a handoff the domain time it finalizes at.
pub(super) struct BranchStop {
    pub(super) mode: ProcessorBranchStopMode,
    pub(super) handoff_snapshot: Option<DomainExecutionSnapshot>,
}

impl BranchStop {
    /// A stop in `mode`, which finalizes at no domain time captured in advance.
    fn ending(mode: ProcessorBranchStopMode) -> Self {
        Self {
            mode,
            handoff_snapshot: None,
        }
    }
}

impl BranchCommands {
    /// The commands `receiver` brings to the branch of `identity`, whose one processor is `branch`'s
    /// and whose deliveries end with `deliveries`.
    pub(super) fn new(
        context: &ProcessorRuntimeContext,
        identity: &ProcessorBranchRunIdentity,
        branch: &BranchRuntime,
        receiver: mpsc::Receiver<ProcessorBranchCommand>,
        deliveries: CancellationToken,
    ) -> Self {
        Self {
            receiver,
            deferred: DeferredCommands::new(deliveries),
            dropped: None,
            checkpoints: CheckpointsWithoutLiveState::of(branch.owner.node.kind),
            runtime: context.runtime_handle.clone(),
            domain: context.domain.clone(),
            processor: identity.processor.clone(),
            incarnation: identity.incarnation,
            state_memory: matches!(
                branch.owner.node.kind,
                ModelKind::Reorderer | ModelKind::Correlator
            )
            .then(|| {
                PendingStateMemory::new(
                    &context.runtime_handle,
                    DomainNodeRef::node_in(
                        context.domain.clone(),
                        branch.owner.node.kind,
                        identity.processor.clone(),
                    ),
                )
            }),
        }
    }

    /// The next command the branch takes between its events, or `None` once the channel closed.
    pub(super) async fn recv(&mut self) -> Option<ProcessorBranchCommand> {
        self.receiver.recv().await
    }

    /// Takes note that the branch acts on `course` from now on, and hands the course back.
    #[inline]
    pub(super) fn acts_on(&mut self, course: UnitCourse) -> UnitCourse {
        self.deferred.owed = self.deferred.owed.acting_on(course);
        course
    }

    /// Takes note that no timer of the branch is due on `course`, or that its unit is `frozen` and
    /// runs none.
    #[inline]
    pub(super) fn has_no_due_timer(&mut self, course: UnitCourse, frozen: bool) {
        self.deferred.owed = OwedResults::without_a_due_timer(course, frozen);
    }

    /// Whether the branch can owe a result as it stands now.
    pub(super) fn owed_results(&self) -> OwedResults {
        self.deferred.owed
    }

    /// Ends the deliveries of a branch that stops in `mode`, if its lifetime ended with it. What it
    /// still holds then goes nowhere.
    pub(super) fn end_deliveries(&self, mode: &Option<ProcessorBranchStopMode>) {
        if let Some(ProcessorBranchStopMode::Evict | ProcessorBranchStopMode::Forget) = mode {
            self.deferred.deliveries.cancel();
        }
    }

    /// Keeps a checkpoint taken between events for the loop's next turn, which runs its work
    /// beside further commands.
    pub(super) fn keep_checkpoint(
        &mut self,
        purpose: ProcessorCheckpointPurpose,
        response: oneshot::Sender<OwnershipHandoffResult<()>>,
    ) {
        self.deferred
            .keep(DeferredCommand::Checkpoint { purpose, response });
    }

    /// Keeps a statement's change of the branch's state, taken between events, for the loop's next
    /// turn, which applies it beside further commands.
    pub(super) fn keep_change(&mut self, change: Box<BranchStateChange>) {
        self.deferred.keep_change(change);
    }

    /// What the branch's processor holds now, for an inspection the branch answers until its next
    /// event ends.
    pub(super) fn held(&self, branch: &mut BranchRuntime, now: Timestamp) -> HeldRowsView {
        match branch.processors.get_mut(&self.processor) {
            Some(node) => node.held_rows_view(now),
            None => HeldRowsView::Unsupported,
        }
    }

    /// How the branch stops once it takes `mode`. A branch that hands over, to a reset too,
    /// captures the domain time it finalizes at now, and one that lost its clock detaches instead.
    pub(super) fn stop(&self, branch: &BranchRuntime, mode: ProcessorBranchStopMode) -> BranchStop {
        let (ProcessorBranchStopMode::Handoff(_) | ProcessorBranchStopMode::Reset(_)) = &mode
        else {
            return BranchStop::ending(mode);
        };
        match branch.domain_clock.snapshot() {
            Ok(snapshot) => BranchStop {
                mode,
                handoff_snapshot: Some(snapshot),
            },
            Err(error) => {
                self.runtime.events().report_error(format!(
                    "processor branch '{}' in domain '{}' lost its clock: {error:#}",
                    self.processor.as_str(),
                    self.domain.as_str(),
                ));
                BranchStop::ending(ProcessorBranchStopMode::Detach)
            }
        }
    }

    /// Takes the branch's one processor out for its next event, or `None` when the branch holds
    /// none: the event then refuses a batch and finds nothing to tick, retry, flush or checkpoint.
    /// [`beside_commands!`] runs an event over it and hands it back with [`Self::put_back`].
    #[inline]
    pub(super) fn take_processor(&self, branch: &mut BranchRuntime) -> Option<RelayProcessorNode> {
        branch.processors.remove(&self.processor)
    }

    /// What the branch answers its commands with while its next event runs over `node`: what the
    /// processor held at `now`, as the event began. The branch counts the event among those it
    /// handled.
    pub(super) fn begin(
        &self,
        node: Option<&mut RelayProcessorNode>,
        events: &mut HandledEvents,
        now: Timestamp,
    ) -> EventBoundary {
        let began = *events;
        events.record();
        self.boundary(node, began, now)
    }

    /// Drives `event`, which runs over the processor [`Self::take_processor`] took, to its end
    /// beside the branch's commands, answering them from `boundary`. The drop that destroys the
    /// processor throws the event away where it waits and returns `None`: the branch keeps the drop,
    /// and [`Self::answer_kept`] ends the branch with it on the loop's next turn.
    ///
    /// `intake` looks at the branch's next batch before the event goes on, each time it does. So the
    /// question about that batch is on its way while the event runs, also when the event never waits.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "polls the one event its branch task hands it: a batch, tick, retry, flush \
                      or checkpoint of the branch's own processor"
        )
    )]
    pub(super) async fn beside<F: Future>(
        &mut self,
        mut event: Pin<&mut F>,
        boundary: &EventBoundary,
        intake: &mut BranchIntake,
    ) -> Option<F::Output> {
        let event = std::pin::pin!(std::future::poll_fn(|context| {
            intake.look_ahead(context);
            event.as_mut().poll(context)
        }));
        match run_beside_commands(event, &mut self.receiver, boundary, &mut self.deferred).await {
            EventEnd::Finished(output) => Some(output),
            EventEnd::Dropped(response) => {
                self.dropped = Some(response);
                None
            }
        }
    }

    /// Puts the processor an event took back into the branch once the event ended or was thrown
    /// away: an event a drop throws away leaves the processor, with everything it holds, to the
    /// branch.
    #[inline]
    pub(super) fn put_back(
        &mut self,
        branch: &mut BranchRuntime,
        node: Option<RelayProcessorNode>,
        now: Timestamp,
    ) {
        if let Some(mut node) = node {
            if let Some(memory) = &mut self.state_memory {
                memory.record(&mut node, now);
            }
            branch.processors.insert(self.processor.clone(), node);
        }
    }

    /// Whether the branch kept a command, or the drop that threw its last event away, for the
    /// loop's next turn to take up.
    pub(super) fn keeps_commands(&self) -> bool {
        self.dropped.is_some() || !self.deferred.is_empty()
    }

    /// Takes up the commands kept for the end of the last event, in the order they arrived, and
    /// returns how the branch stops if one of them, or the drop that threw the event away, stops it.
    /// A statement's change of the branch's state follows them, unless the branch stops. A
    /// checkpoint's own work, a WASM guest's save included, and a change run beside further commands
    /// like any event.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the retained processor branch takes up its kept commands between its events"
        )
    )]
    pub(super) async fn answer_kept(
        &mut self,
        branch: &mut BranchRuntime,
        intake: &mut BranchIntake,
        events: &mut HandledEvents,
    ) -> Option<BranchStop> {
        loop {
            if let Some(response) = self.dropped.take() {
                let mode = ProcessorBranchStopMode::Discard(response);
                return self.end_without_change(BranchStop::ending(mode));
            }
            // A branch takes this turn between every two events and almost never keeps a command:
            // only a kept command costs budget, and only the work of a checkpoint or a change,
            // boxed so that the turn that finds nothing kept moves no room for it, is awaited.
            let Some(command) = self.deferred.next() else {
                let change = self.deferred.take_change()?;
                nervix_primitives::task::consume_budget().await;
                Box::pin(self.change_state(branch, intake, events, change)).await;
                continue;
            };
            nervix_primitives::task::consume_budget().await;
            let (purpose, response) = match command {
                DeferredCommand::Checkpoint { purpose, response } => (purpose, response),
                DeferredCommand::Stop(mode) => {
                    let stop = self.stop(branch, mode);
                    return self.end_without_change(stop);
                }
                DeferredCommand::Closed => {
                    let mode = ProcessorBranchStopMode::Detach;
                    return self.end_without_change(BranchStop::ending(mode));
                }
            };
            let checkpointed = Box::pin(self.checkpoint(branch, intake, *events, purpose)).await;
            let Some(result) = checkpointed else {
                // A drop threw the checkpoint away: the branch's end answers its requester, and
                // the next turn takes the drop.
                continue;
            };
            response
                .send(result)
                .means_peer_left("processor branch checkpoint requester");
        }
    }

    /// Lets go of a statement's change kept beside the commands, for a branch that stops as `stop`
    /// says. The statement learns at once that the branch did not begin the change.
    fn end_without_change(&mut self, stop: BranchStop) -> Option<BranchStop> {
        drop(self.deferred.take_change());
        Some(stop)
    }

    /// Runs a checkpoint of `purpose` as an event beside the branch's commands, or returns `None`
    /// once the drop that destroys the processor threw it away, which the branch keeps.
    async fn checkpoint(
        &mut self,
        branch: &mut BranchRuntime,
        intake: &mut BranchIntake,
        events: HandledEvents,
        purpose: ProcessorCheckpointPurpose,
    ) -> Option<OwnershipHandoffResult<()>> {
        let clock = match branch.domain_clock.snapshot() {
            Ok(clock) => clock,
            Err(error) => {
                return Some(Err(OwnershipHandoffError::checkpoint(format!(
                    "processor branch '{}' in domain '{}' lost its clock: {error:#}",
                    self.processor.as_str(),
                    self.domain.as_str(),
                ))));
            }
        };
        let now = clock.now();
        let mut node = self.take_processor(branch);
        // A checkpoint is not one of the events the branch counts.
        let boundary = self.boundary(node.as_mut(), events, now);
        let result = {
            let checkpointed = node.as_mut();
            let running = &mut *branch;
            let checkpoint = std::pin::pin!(async move {
                match checkpointed {
                    Some(node) => node.checkpoint_live_state(running, now, purpose).await,
                    None => Ok(()),
                }
            });
            self.beside(checkpoint, &boundary, intake).await
        };
        self.put_back(branch, node, now);
        result
    }

    /// Applies a statement's change of the branch's state as one of the branch's events, beside its
    /// commands. A branch that lost its clock lets go of the change, which tells the statement that
    /// it changed nothing; the loop's next turn reports the loss and ends the branch.
    async fn change_state(
        &mut self,
        branch: &mut BranchRuntime,
        intake: &mut BranchIntake,
        events: &mut HandledEvents,
        change: Box<BranchStateChange>,
    ) {
        let Ok(clock) = branch.domain_clock.snapshot() else {
            return;
        };
        let now = clock.now();
        let mut node = self.take_processor(branch);
        let boundary = self.begin(node.as_mut(), events, now);
        {
            let changed = node.as_mut();
            let change = std::pin::pin!(async move {
                if let Some(node) = changed {
                    node.change_state(now, *change).await;
                }
            });
            // A drop that throws the change away also takes the state it changed, and the loop's
            // next turn takes the drop.
            self.beside(change, &boundary, intake).await;
        }
        self.put_back(branch, node, now);
    }

    /// What the branch answers its commands with while an event runs over `node`: what the
    /// processor held at `now`, once the branch had handled `events`.
    fn boundary(
        &self,
        node: Option<&mut RelayProcessorNode>,
        events: HandledEvents,
        now: Timestamp,
    ) -> EventBoundary {
        let held = match node {
            Some(node) => {
                if let Some(memory) = &self.state_memory
                    && let Some(held) = memory.cached(&node.applied_revision, now)
                {
                    held
                } else {
                    node.held_rows_view(now)
                }
            }
            None => HeldRowsView::Unsupported,
        };
        EventBoundary {
            incarnation: self.incarnation,
            events,
            held,
            checkpoints: self.checkpoints,
        }
    }
}
