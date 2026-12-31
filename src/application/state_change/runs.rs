//! The runs of state changes that statements of other nodes asked this node for.
//!
//! Layer: control plane.
//! - **Owns.** Which runs each asking process started here, stopped and let go of; starting a run
//!   once however often its request arrives, and never after its asker let go of it; keeping what a
//!   run ended with until the asker has it or is gone, for which a node that turns off waits; and
//!   the tasks of these runs and of what this node's own statements still have to tell other nodes.
//! - **Depends on.** The run of a change on this node, the identities the interconnect
//!   authenticates, and the end of a peer's process.
//! - **Must not know.** What a run changes, how an asker follows its runs, or what a statement
//!   answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeMap, future::Future};

use ahash::RandomState;
use error_stack::ResultExt as _;
use nervix_interconnect::{
    RemoteOperationFailure, RemoteOperationSubject,
    state_change::{
        StartStateChangeRequest, StartStateChangeResponse, StateChangeRunAnswer, StateChangeRunEnd,
        StateChangeRunEnding, StateChangeRunRequest, StateChangeRunStep, StateChangeRunStepRequest,
    },
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, FailedBranchChanges, StateChangeCounts,
};
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{CancellationToken, Notify, watch},
    task::TaskTracker,
};
use tracing::warn;

use crate::application::{
    AppError, session_service::SessionServiceImpl, shutdown::ShutdownDeadline,
};

/// The runs other nodes asked this node for, and the tasks of state changes that outlast whoever
/// began them.
#[derive(Default)]
pub(in crate::application) struct StateChangeRuns {
    askers: DashMap<AskingProcess, AskedRuns, RandomState>,
    tasks: TaskTracker,
    /// Cancelled once this node is turning off and runs its units no more, which ends the runs that
    /// wait for one.
    units_ended: CancellationToken,
    /// Notified whenever an asker let go of a run or is gone.
    let_go: Notify,
}

/// One process of a node that asks this node for runs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AskingProcess {
    node: ClusterNodeName,
    process_epoch: u64,
}

impl AskingProcess {
    /// The process that issued the identity of `run`.
    fn of(run: &CoordinationIdentity) -> Self {
        Self {
            node: run.coordinator().clone(),
            process_epoch: run.process_epoch(),
        }
    }
}

/// The runs one process asked for, by the sequence of their identities. A process issues its
/// sequences in ascending order and uses none of them twice.
#[derive(Default)]
struct AskedRuns {
    kept: BTreeMap<u64, KeptRun>,
    /// The highest sequence of a run the process let go of, or stopped before this node had it. A
    /// request for an unknown run up to there may be a late delivery, so it starts nothing.
    settled_through: Option<u64>,
}

/// A run this node has: it goes on, or it ended and its asker has not let it go.
struct KeptRun {
    stop: CancellationToken,
    /// What the run ended with, once it did.
    end: watch::Receiver<Option<StateChangeRunEnd>>,
}

/// What a request to start a run comes to.
enum RunStart {
    /// The run is new, and whoever holds this carries it out.
    New(NewRun),
    /// An earlier delivery of the request started it.
    Known,
    /// The process stopped or let go of this run or of a later one.
    Overtaken,
    /// This node runs its units no more, so the end of a new run might reach nobody.
    TurnsOff,
}

/// The side of a run that carries it out.
struct NewRun {
    stop: CancellationToken,
    end: watch::Sender<Option<StateChangeRunEnd>>,
}

impl AskedRuns {
    /// Decides on a request to start the run `sequence`. No run begins once `units_ended`. A run
    /// that began before is in this record by then, so the wait for its asker finds it.
    fn start(&mut self, sequence: u64, units_ended: &CancellationToken) -> RunStart {
        if self.kept.contains_key(&sequence) {
            return RunStart::Known;
        }
        if self
            .settled_through
            .is_some_and(|settled| sequence <= settled)
        {
            return RunStart::Overtaken;
        }
        if units_ended.is_cancelled() {
            return RunStart::TurnsOff;
        }
        let stop = CancellationToken::new();
        let (end, ended) = watch::channel(None);
        self.kept.insert(
            sequence,
            KeptRun {
                stop: stop.clone(),
                end: ended,
            },
        );
        RunStart::New(NewRun { stop, end })
    }

    /// Stops a run and keeps it for its end. A run this node does not have is not started later.
    fn stop(&mut self, sequence: u64) {
        match self.kept.get(&sequence) {
            Some(run) => run.stop.cancel(),
            None => self.settle(sequence),
        }
    }

    /// Lets go of a run, which stops when it still goes on.
    fn release(&mut self, sequence: u64) {
        if let Some(run) = self.kept.remove(&sequence) {
            run.stop.cancel();
        }
        self.settle(sequence);
    }

    fn settle(&mut self, sequence: u64) {
        self.settled_through = self.settled_through.max(Some(sequence));
    }

    fn end_of(&self, sequence: u64) -> Option<watch::Receiver<Option<StateChangeRunEnd>>> {
        self.kept.get(&sequence).map(|run| run.end.clone())
    }

    /// Stops every run whose asker is gone.
    fn abandon(self) {
        for run in self.kept.into_values() {
            run.stop.cancel();
        }
    }
}

impl StateChangeRuns {
    /// Runs `task` until it ends. Whoever hands it over ends it when this node turns off.
    pub(super) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        self.tasks.spawn(task);
    }

    /// Waits for the last run and delivery of this node, which end once its drain support stops.
    pub(in crate::application) async fn finish(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Resolves once this node is turning off and runs its units no more.
    pub(super) async fn units_ended(&self) {
        self.units_ended.cancelled().await;
    }

    /// A process that has not let go of every run it asked this node for, if there is one.
    fn asker_with_a_run(&self) -> Option<AskingProcess> {
        // One entry for each process of another node that asked for a run and has not ended.
        for asked in &self.askers {
            if !asked.kept.is_empty() {
                return Some(asked.key().clone());
            }
        }
        None
    }

    /// What this node knows of the run `run`, once it ended.
    fn end_of(
        &self,
        run: &CoordinationIdentity,
    ) -> Option<watch::Receiver<Option<StateChangeRunEnd>>> {
        let asked = self.askers.get(&AskingProcess::of(run))?;
        asked.end_of(run.sequence())
    }

    /// Forgets a process that ended and stops its runs, which nobody waits for any more.
    fn forget(&self, asker: &AskingProcess) {
        if let Some((_, asked)) = self.askers.remove(asker) {
            asked.abandon();
        }
        self.let_go.notify_waiters();
    }
}

impl SessionServiceImpl {
    /// Lets other nodes start, stop and let go of runs on this node. They learn how a run ended
    /// through the drain exchange, from [`Self::answer_state_change_run`].
    pub(in crate::application) fn register_state_change_handlers(
        &self,
    ) -> error_stack::Result<(), AppError> {
        let interconnect = &self.inner.interconnect;
        let service = self.clone();
        interconnect
            .register_handler::<StartStateChangeRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move { service.start_asked_run(request) }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)?;
        let service = self.clone();
        interconnect
            .register_handler::<StateChangeRunStepRequest, _, _>(move |_context, request| {
                let service = service.clone();
                async move { service.step_asked_run(&request) }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }

    /// Ends the runs other nodes asked for, now that this node is turning off and runs its units no
    /// more, and waits until each of these nodes knows how far its run came, but no longer than
    /// `deadline`. A statement goes on from there; one that does not know starts the unit's part
    /// over.
    pub(in crate::application) async fn end_asked_state_changes(&self, deadline: ShutdownDeadline) {
        let told = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(deadline.remaining(), self.asked_runs_let_go())
        )
        .await;
        if told.is_err() {
            warn!(
                shutdown_timeout = %humantime::format_duration(deadline.timeout()),
                "timed out telling the nodes that asked for state changes how far they came"
            );
        }
    }

    /// Waits until every asker let go of its runs. A node that is not live is not waited for.
    async fn asked_runs_let_go(&self) {
        let runs = &self.inner.state_change_runs;
        runs.units_ended.cancel();
        loop {
            nervix_primitives::task::consume_budget().await;
            let let_go = runs.let_go.notified();
            let Some(asker) = runs.asker_with_a_run() else {
                return;
            };
            nervix_primitives::select! {
                () = let_go => {}
                () = self.inner.interconnect.target_left(&asker.node) => runs.forget(&asker),
            }
        }
    }

    /// Decides on the runs the process that issued `run` asked for. This node follows a process
    /// from its first request to its end, and then forgets its runs.
    fn with_asked_runs<T>(
        &self,
        run: &CoordinationIdentity,
        decide: impl FnOnce(&mut AskedRuns) -> T,
    ) -> T {
        let runs = &self.inner.state_change_runs;
        match runs.askers.entry(AskingProcess::of(run)) {
            Entry::Occupied(mut known) => decide(known.get_mut()),
            Entry::Vacant(first) => {
                let asker = first.key().clone();
                let mut asked = first.insert(AskedRuns::default());
                let service = self.clone();
                runs.spawn(async move {
                    let interconnect = &service.inner.interconnect;
                    let ended = interconnect.peer_run_ended(&asker.node, asker.process_epoch);
                    let stopping = &service.inner.drain_support_shutdown;
                    if stopping.run_until_cancelled(ended).await.is_some() {
                        service.inner.state_change_runs.forget(&asker);
                    }
                });
                decide(asked.value_mut())
            }
        }
    }

    fn start_asked_run(&self, request: StartStateChangeRequest) -> StartStateChangeResponse {
        let sequence = request.run.sequence();
        let units_ended = &self.inner.state_change_runs.units_ended;
        let start = self.with_asked_runs(&request.run, |asked| asked.start(sequence, units_ended));
        let NewRun { stop, end } = match start {
            RunStart::New(run) => run,
            RunStart::Known => return StartStateChangeResponse::Started,
            RunStart::Overtaken => return StartStateChangeResponse::Overtaken,
            RunStart::TurnsOff => return StartStateChangeResponse::TurnsOff,
        };
        let service = self.clone();
        self.inner.state_change_runs.spawn(async move {
            let StartStateChangeRequest {
                unit,
                change,
                scope,
                ..
            } = request;
            let run = service.run_state_change(&change, unit, scope, &stop);
            let stopping = &service.inner.drain_support_shutdown;
            if let Some(ended) = stopping.run_until_cancelled(run).await {
                end.send_replace(Some(ended));
            }
        });
        StartStateChangeResponse::Started
    }

    /// Stops a run or lets go of it, as the process that asked for it says.
    fn step_asked_run(&self, request: &StateChangeRunStepRequest) {
        let sequence = request.run.sequence();
        self.with_asked_runs(&request.run, |asked| match request.step {
            StateChangeRunStep::Stop => asked.stop(sequence),
            StateChangeRunStep::Release => asked.release(sequence),
        });
        self.inner.state_change_runs.let_go.notify_waiters();
    }

    /// Answers the process that asked for a run once the run ended.
    pub(in crate::application) async fn answer_state_change_run(
        &self,
        request: StateChangeRunRequest,
    ) -> StateChangeRunAnswer {
        let Some(mut end) = self.inner.state_change_runs.end_of(&request.run) else {
            return StateChangeRunAnswer::Unknown;
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(end) = end.borrow_and_update().as_ref() {
                return StateChangeRunAnswer::Ended(end.clone());
            }
            if end.changed().await.is_ok() {
                continue;
            }
            if self.inner.drain_support_shutdown.is_cancelled() {
                // The run was cut because this node is turning off. Its asker goes on when the
                // node is gone or another one runs the unit, and hears of either by itself.
                return std::future::pending().await;
            }
            let subject = RemoteOperationSubject::domain(&request.domain);
            return StateChangeRunAnswer::Ended(StateChangeRunEnd {
                counts: StateChangeCounts::default(),
                failed: FailedBranchChanges::default(),
                confirmed: None,
                ending: StateChangeRunEnding::Refused(RemoteOperationFailure::failed(
                    subject,
                    "the run's task ended before the run did",
                )),
            });
        }
    }
}

#[cfg(test)]
#[path = "runs_tests.rs"]
mod tests;
