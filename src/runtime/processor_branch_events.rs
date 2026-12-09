//! What a processor branch task answers while one of its events runs.
//!
//! Layer: data plane.
//! - **Owns.** The commands a branch task answers beside the event it is running — an inspection,
//!   from what the branch held as the event began, and a checkpoint its processor needs no live
//!   state for — the commands it keeps for the event's end, the drop that ends the event where it
//!   waits, and taking the branch's one processor out for each event and back.
//! - **Depends on.** The branch task's command channel, the branch's runtime and the held-rows view
//!   of its processor.
//! - **Must not know.** What an event does, a processor's live state or the unit that sends the
//!   commands.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::VecDeque, future::Future, pin::Pin, task::Poll};

use super::{
    processor_branch_task::{
        ProcessorBranchCommand, ProcessorBranchRunIdentity, ProcessorBranchStopMode,
        ProcessorRuntimeContext,
    },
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
            ModelKind::Junction | ModelKind::Reorderer | ModelKind::Correlator => Self {
                backup_cut: true,
                ownership_handoff: true,
            },
            // An inferencer publishes its carried state at the end of every batch that advances
            // it, and the checkpoint that completed a WASM guest's last callback already holds the
            // guest's state, so a backup cut takes what they published. A handoff moves the live
            // state, which an event may be changing: it waits for the event's end.
            ModelKind::Inferencer | ModelKind::WasmProcessor => Self {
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

/// The commands a branch task keeps for the end of its event, in the order they arrived.
pub(super) struct DeferredCommands {
    queue: VecDeque<DeferredCommand>,
    /// Whether the command channel closed, which leaves nothing more to take from it.
    closed: bool,
}

impl DeferredCommands {
    pub(super) fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            closed: false,
        }
    }

    /// Keeps `command` for the end of the event.
    pub(super) fn keep(&mut self, command: DeferredCommand) {
        self.queue.push_back(command);
    }

    /// The command kept longest, which the branch takes up before any other.
    pub(super) fn next(&mut self) -> Option<DeferredCommand> {
        self.queue.pop_front()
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
/// checkpoint its processor needs no live state for is answered at once. Every other checkpoint,
/// every other stop and the end of the channel are kept for the event's end, in the order they
/// arrived: a planned stop still lets the event finish the work in hand. The drop that destroys the
/// processor waits for nothing: the event is dropped where it waits, and what it was doing is
/// thrown away.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained processor branch answers its commands beside every event it runs"
    )
)]
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "polls the one event its branch task hands it: a batch, tick, retry, flush or \
                  checkpoint of the branch's own processor"
    )
)]
pub(super) async fn run_beside_commands<F: Future>(
    mut event: Pin<&mut F>,
    commands: &mut mpsc::Receiver<ProcessorBranchCommand>,
    boundary: &EventBoundary,
    deferred: &mut DeferredCommands,
) -> EventEnd<F::Output> {
    // Most events need no wait: one that ends on its first poll ends before any command is taken,
    // as it would have in the select below.
    let first = std::future::poll_fn(|context| Poll::Ready(event.as_mut().poll(context))).await;
    if let Poll::Ready(output) = first {
        return EventEnd::Finished(output);
    }
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            output = event.as_mut() => return EventEnd::Finished(output),
            command = commands.recv(), if deferred.takes_commands() => match command {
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
                Some(ProcessorBranchCommand::Stop(ProcessorBranchStopMode::Discard(response))) => {
                    return EventEnd::Dropped(response);
                }
                Some(ProcessorBranchCommand::Stop(mode)) => {
                    deferred.keep(DeferredCommand::Stop(mode));
                }
                None => deferred.close(),
            },
        }
    }
}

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
    /// The commands `receiver` brings to the branch of `identity`, whose one processor is `branch`'s.
    pub(super) fn new(
        context: &ProcessorRuntimeContext,
        identity: &ProcessorBranchRunIdentity,
        branch: &BranchRuntime,
        receiver: mpsc::Receiver<ProcessorBranchCommand>,
    ) -> Self {
        Self {
            receiver,
            deferred: DeferredCommands::new(),
            dropped: None,
            checkpoints: CheckpointsWithoutLiveState::of(branch.owner.node.kind),
            runtime: context.runtime_handle.clone(),
            domain: context.domain.clone(),
            processor: identity.processor.clone(),
            incarnation: identity.incarnation,
        }
    }

    /// The next command the branch takes between its events, or `None` once the channel closed.
    pub(super) async fn recv(&mut self) -> Option<ProcessorBranchCommand> {
        self.receiver.recv().await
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

    /// What the branch's processor holds now, for an inspection the branch answers until its next
    /// event ends.
    pub(super) fn held(&self, branch: &mut BranchRuntime, now: Timestamp) -> HeldRowsView {
        match branch.processors.get_mut(&self.processor) {
            Some(node) => node.held_rows_view(now),
            None => HeldRowsView::Unsupported,
        }
    }

    /// How the branch stops once it takes `mode`. A handoff captures the domain time it finalizes
    /// at now, and a branch that lost its clock detaches instead of handing off.
    pub(super) fn stop(&self, branch: &BranchRuntime, mode: ProcessorBranchStopMode) -> BranchStop {
        let ProcessorBranchStopMode::Handoff(_) = &mode else {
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

    /// Runs `event`, which can change what the branch holds, to its end beside the branch's
    /// commands, and counts it among the events the branch handled. Inspections answered meanwhile
    /// read what the branch held at `now`, as the event began. The drop that destroys the processor
    /// throws the event away where it waits and returns `None`: the branch keeps the drop, and
    /// [`Self::answer_kept`] ends the branch with it on the loop's next turn.
    pub(super) async fn run<T>(
        &mut self,
        branch: &mut BranchRuntime,
        events: &mut HandledEvents,
        now: Timestamp,
        event: impl AsyncFnOnce(&mut BranchRuntime, Option<&mut RelayProcessorNode>) -> T,
    ) -> Option<T> {
        let began = *events;
        events.record();
        match self.drive(branch, began, now, event).await {
            EventEnd::Finished(output) => Some(output),
            EventEnd::Dropped(response) => {
                self.dropped = Some(response);
                None
            }
        }
    }

    /// Takes up the commands kept for the end of the last event, in the order they arrived, and
    /// returns how the branch stops if one of them, or the drop that threw the event away, stops it.
    /// A checkpoint's own work, a WASM guest's save included, runs beside further commands like any
    /// event.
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
        events: HandledEvents,
    ) -> Option<BranchStop> {
        loop {
            if let Some(response) = self.dropped.take() {
                let mode = ProcessorBranchStopMode::Discard(response);
                return Some(BranchStop::ending(mode));
            }
            // A branch takes this turn between every two events and almost never keeps a command:
            // only a kept command costs budget, and only a checkpoint's work, boxed so that the
            // turn that finds nothing kept moves no room for it, is awaited.
            let command = self.deferred.next()?;
            nervix_primitives::task::consume_budget().await;
            let (purpose, response) = match command {
                DeferredCommand::Checkpoint { purpose, response } => (purpose, response),
                DeferredCommand::Stop(mode) => return Some(self.stop(branch, mode)),
                DeferredCommand::Closed => {
                    return Some(BranchStop::ending(ProcessorBranchStopMode::Detach));
                }
            };
            let Some(result) = Box::pin(self.checkpoint(branch, events, purpose)).await else {
                // A drop threw the checkpoint away: the branch's end answers its requester, and
                // the next turn takes the drop.
                continue;
            };
            response
                .send(result)
                .means_peer_left("processor branch checkpoint requester");
        }
    }

    /// Runs a checkpoint of `purpose` as an event beside the branch's commands, or returns `None`
    /// once the drop that destroys the processor threw it away, which the branch keeps.
    async fn checkpoint(
        &mut self,
        branch: &mut BranchRuntime,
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
        let checkpoint = async |branch: &mut BranchRuntime,
                                node: Option<&mut RelayProcessorNode>| {
            let Some(node) = node else {
                return Ok(());
            };
            node.checkpoint_live_state(branch, now, purpose).await
        };
        match self.drive(branch, events, now, checkpoint).await {
            EventEnd::Finished(result) => Some(result),
            EventEnd::Dropped(response) => {
                self.dropped = Some(response);
                None
            }
        }
    }

    /// Takes the branch's one processor out for `event`, drives it beside the branch's commands and
    /// puts the processor back: an event a drop throws away leaves the processor, with everything
    /// it holds, to the branch. Commands answered meanwhile read what the processor held at `now`,
    /// once the branch had handled `events`. A branch whose processor is not instantiated runs the
    /// event without one, which refuses a batch and finds nothing to tick, retry, flush or
    /// checkpoint.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "drives the one event its branch task hands it: a batch, \
                                   tick, retry, flush or checkpoint of the branch's own \
                                   processor")
    )]
    async fn drive<T>(
        &mut self,
        branch: &mut BranchRuntime,
        events: HandledEvents,
        now: Timestamp,
        event: impl AsyncFnOnce(&mut BranchRuntime, Option<&mut RelayProcessorNode>) -> T,
    ) -> EventEnd<T> {
        let mut node = branch.processors.remove(&self.processor);
        let held = match node.as_mut() {
            Some(node) => node.held_rows_view(now),
            None => HeldRowsView::Unsupported,
        };
        let boundary = EventBoundary {
            incarnation: self.incarnation,
            events,
            held,
            checkpoints: self.checkpoints,
        };
        let end = {
            let event = std::pin::pin!(event(branch, node.as_mut()));
            run_beside_commands(event, &mut self.receiver, &boundary, &mut self.deferred).await
        };
        if let Some(node) = node {
            branch.processors.insert(self.processor.clone(), node);
        }
        end
    }
}
