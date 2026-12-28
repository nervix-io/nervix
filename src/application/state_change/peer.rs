//! The run of a state change that this node asks another node for.
//!
//! Layer: control plane.
//! - **Owns.** Starting one run on the node that runs a unit, following it to its end, stopping it
//!   when the statement is cancelled, and letting the node forget it whatever became of the
//!   statement. It decides when a run is lost: when its end can no longer be learnt, or no longer
//!   counts.
//! - **Depends on.** The interconnect's requests and the drain exchange, membership and this node's
//!   probes of the others, and the schedule the statement follows.
//! - **Must not know.** What the other node does in a run, what a statement counts across its runs,
//!   or what it answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::future::Future;

use nervix_interconnect::{
    InterconnectRequest, RetryEnd, Transport,
    state_change::{
        StartStateChangeRequest, StartStateChangeResponse, StateChangeRunAnswer, StateChangeRunEnd,
        StateChangeRunEnding, StateChangeRunRequest, StateChangeRunStep, StateChangeRunStepRequest,
        StateChangeScope, StateTableChange,
    },
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, FailedBranchChanges, StateChangeCounts, Unit,
};
use nervix_primitives::sync::CancellationToken;
use tracing::{debug, warn};

use super::coordinator::FollowedSchedule;
use crate::application::{
    entity_gate::{AskAgain, AskedPeer},
    session_service::SessionServiceImpl,
};

/// What a statement learns of a run it asked another node for.
pub(super) enum AskedRun {
    /// The run ended, and the node told how.
    Ended(StateChangeRunEnd),
    /// The run's end cannot be learnt any more: the node lost the run or left the cluster, or no
    /// request reaches it. What the run changed is unknown. Or another node took the unit over
    /// without the state the run changes, so its end says nothing about the unit.
    Lost,
    /// This node cannot ask any node for the run.
    Unaskable,
}

/// One run of `change` in `unit`, asked of `node`.
pub(super) struct PeerRun<'a> {
    pub(super) service: &'a SessionServiceImpl,
    pub(super) node: &'a ClusterNodeName,
    pub(super) change: &'a StateTableChange,
    pub(super) unit: Unit,
    /// The schedule the statement follows, which tells when another node runs the unit.
    pub(super) schedule: &'a mut FollowedSchedule,
    pub(super) stop: &'a CancellationToken,
}

/// Why a wait for a node to become reachable ended.
enum Reachable {
    /// The node may answer now.
    Again,
    /// The statement was cancelled.
    Stopped,
    /// Another node runs the unit, or none does.
    PlacedElsewhere,
}

impl PeerRun<'_> {
    /// Has the node carry the run out in the branches of `scope`, and waits for the run's end.
    pub(super) async fn carry_out(mut self, scope: StateChangeScope) -> AskedRun {
        loop {
            nervix_primitives::task::consume_budget().await;
            let run = match self.service.inner.interconnect.next_coordination_identity() {
                Ok(run) => run,
                Err(error) => {
                    self.warn(
                        &format_args!("{error:#}"),
                        "this node cannot identify a run of a state change",
                    );
                    return AskedRun::Unaskable;
                }
            };
            // Held from before the first request leaves until the run's end arrived, or until the
            // statement gives up on it: the node keeps nothing of the run afterwards.
            let held = HeldRun {
                service: self.service.clone(),
                node: self.node.clone(),
                run,
            };
            match self.start(&held.run, &scope).await {
                Started::Runs => return self.follow(held).await,
                Started::Stopped => return self.stop_and_collect(&held.run).await,
                // The node let go of a run this process asked for later, so it took this one for a
                // late delivery and began nothing. A fresh identity comes after both.
                Started::Overtaken => {}
                Started::TurnsOff { process } => {
                    drop(held);
                    self.until_turned_off(process).await;
                    return AskedRun::Ended(StateChangeRunEnd {
                        counts: StateChangeCounts::default(),
                        failed: FailedBranchChanges::default(),
                        confirmed: None,
                        ending: StateChangeRunEnding::NodeTurnsOff {
                            after: scope.after().cloned(),
                        },
                    });
                }
                Started::Lost => return AskedRun::Lost,
                Started::Unaskable => return AskedRun::Unaskable,
            }
        }
    }

    async fn start(&mut self, run: &CoordinationIdentity, scope: &StateChangeScope) -> Started {
        let request = StartStateChangeRequest {
            run: run.clone(),
            unit: self.unit,
            change: self.change.clone(),
            scope: scope.clone(),
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let interconnect = &self.service.inner.interconnect;
            let process = interconnect.peer_run(self.node);
            let delivery = interconnect
                .retry::<StartStateChangeRequest>(self.node)
                .until_answered(|| interconnect.request(self.node, request.clone()));
            let taken_over = self
                .schedule
                .loses_state_since(self.unit, self.change.revision);
            let answered = nervix_primitives::select! {
                biased;
                () = self.stop.cancelled() => return Started::Stopped,
                () = taken_over => return Started::Lost,
                answered = delivery => answered,
            };
            let error = match answered {
                Ok(StartStateChangeResponse::Started) => return Started::Runs,
                Ok(StartStateChangeResponse::Overtaken) => return Started::Overtaken,
                Ok(StartStateChangeResponse::TurnsOff) => return Started::TurnsOff { process },
                Err(error) => error,
            };
            if RetryEnd::of(&error) != Some(RetryEnd::MemberLeft) {
                self.warn(
                    &format_args!("{error:#}"),
                    "a run of a state change cannot be asked for",
                );
                return Started::Unaskable;
            }
            debug!(node = %self.node, run = %run, "the node a run is asked of is not live");
            let node = self.node;
            match self
                .until_reachable(interconnect.target_returned(node))
                .await
            {
                Reachable::Again => {}
                Reachable::Stopped => return Started::Stopped,
                Reachable::PlacedElsewhere => return Started::Lost,
            }
        }
    }

    /// Waits for the end of the run `held`, which the node began. A node whose run ended because it
    /// turns off is waited for as well, until it is back or another one runs the unit.
    async fn follow(&mut self, held: HeldRun) -> AskedRun {
        let interconnect = &self.service.inner.interconnect;
        let node = self.node;
        let mut schedule = self.schedule.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            let asked = nervix_primitives::select! {
                biased;
                () = self.stop.cancelled() => None,
                () = schedule.loses_state_since(self.unit, self.change.revision) => {
                    return AskedRun::Lost;
                }
                asked = self.ask_for_end(&held.run) => Some(asked),
            };
            let Some(asked) = asked else {
                return self.stop_and_collect(&held.run).await;
            };
            let unanswered = match asked.answer {
                Ok(StateChangeRunAnswer::Ended(end)) => {
                    // A node that turns off goes once this process let go of the run.
                    drop(held);
                    if let StateChangeRunEnding::NodeTurnsOff { .. } = end.ending {
                        self.until_turned_off(asked.run).await;
                    }
                    return AskedRun::Ended(end);
                }
                Ok(StateChangeRunAnswer::Unknown) => return AskedRun::Lost,
                Err(unanswered) => unanswered,
            };
            self.warn(
                &format_args!("{:#}", unanswered.report),
                "a node did not tell how its run of a state change ended",
            );
            let reachable = Self::until_asked_again(interconnect, node, unanswered.ask_again);
            match self.until_reachable(reachable).await {
                Reachable::Again => {}
                Reachable::Stopped => return self.stop_and_collect(&held.run).await,
                Reachable::PlacedElsewhere => return AskedRun::Lost,
            }
        }
    }

    /// Stops the run and learns what it did until then. A node that is not live is not waited for,
    /// and neither is one this node cannot reach: whoever cancelled the statement waits for its
    /// answer, and other members may count the node as live for much longer.
    async fn stop_and_collect(&self, run: &CoordinationIdentity) -> AskedRun {
        let interconnect = &self.service.inner.interconnect;
        let probes = self.service.inner.cluster.run_probes_watch();
        let collected = async {
            self.service
                .tell_run(self.node, run, StateChangeRunStep::Stop)
                .await;
            match self.ask_for_end(run).await.answer {
                Ok(StateChangeRunAnswer::Ended(end)) => AskedRun::Ended(end),
                Ok(StateChangeRunAnswer::Unknown) => AskedRun::Lost,
                Err(unanswered) => {
                    self.warn(
                        &format_args!("{:#}", unanswered.report),
                        "a node did not tell how its stopped run of a state change ended",
                    );
                    AskedRun::Lost
                }
            }
        };
        nervix_primitives::select! {
            biased;
            collected = collected => collected,
            () = interconnect.target_left(self.node) => AskedRun::Lost,
            () = probes.until_unreachable(self.node) => AskedRun::Lost,
        }
    }

    /// Asks the node how `run` ended. The answer comes once the run ended.
    async fn ask_for_end(&self, run: &CoordinationIdentity) -> AskedPeer<StateChangeRunAnswer> {
        self.service
            .ask_peer_drain(
                self.node,
                |coordination| StateChangeRunRequest {
                    coordination,
                    run: run.clone(),
                    domain: self.change.domain.clone(),
                },
                |_| {},
            )
            .await
    }

    /// Waits until the node, which turns off as `process`, is back, for as long as the statement
    /// goes on and no other node runs the unit.
    async fn until_turned_off(&mut self, process: Option<u64>) {
        let interconnect = &self.service.inner.interconnect;
        let next_process = AskAgain::AfterRunEnds(process);
        let reachable = Self::until_asked_again(interconnect, self.node, next_process);
        self.until_reachable(reachable).await;
    }

    /// Resolves once `node` may be asked again, as `ask_again` says.
    ///
    /// An answer that came before this node knew the process that gave it names none whose end could
    /// be waited for, and that process may have ended since. The node is then asked again as soon as
    /// its process is known: the same process gives the same answer, which names it this time.
    async fn until_asked_again(
        interconnect: &Transport,
        node: &ClusterNodeName,
        ask_again: AskAgain,
    ) {
        let process_is_known = async {
            if ask_again != AskAgain::AfterRunEnds(None) {
                return std::future::pending().await;
            }
            let mut processes = interconnect.subscribe_peer_runs();
            loop {
                nervix_primitives::task::consume_budget().await;
                // Marked seen before the read, so a process that connects after it wakes the wait.
                processes.mark_seen();
                if interconnect.peer_run(node).is_some() || !processes.changed().await {
                    return;
                }
            }
        };
        nervix_primitives::select! {
            biased;
            () = ask_again.wait(interconnect, node) => {}
            () = process_is_known => {}
        }
    }

    /// Waits for `reachable`, the event after which the node may answer, for as long as the
    /// statement goes on and the node is the one that runs the unit.
    async fn until_reachable(&mut self, reachable: impl Future<Output = ()>) -> Reachable {
        nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => Reachable::Stopped,
            () = self.schedule.runs_no_more_on(self.node, self.change, self.unit) => {
                Reachable::PlacedElsewhere
            }
            () = reachable => Reachable::Again,
        }
    }

    fn warn(&self, error: &std::fmt::Arguments<'_>, what: &str) {
        let target = self.change.target.node_ref();
        warn!(
            node = %self.node,
            domain = self.change.domain.as_str(),
            kind = target.kind.as_str(),
            target = target.identifier.as_str(),
            unit = ?self.unit,
            %error,
            "{what}"
        );
    }
}

/// What became of the request that starts a run.
enum Started {
    Runs,
    /// The statement was cancelled. Whether the node has the run is unknown.
    Stopped,
    /// The node takes the run for one its asker let go of, and began nothing.
    Overtaken,
    /// The node turns off, as the process given where this node knows it, and began nothing.
    TurnsOff {
        process: Option<u64>,
    },
    Lost,
    Unaskable,
}

/// A run another node has or may still get. Dropping it, for whatever reason the statement needs
/// the run no longer, lets the node forget the run and stops what goes on of it.
struct HeldRun {
    service: SessionServiceImpl,
    node: ClusterNodeName,
    run: CoordinationIdentity,
}

impl Drop for HeldRun {
    fn drop(&mut self) {
        let service = self.service.clone();
        let node = self.node.clone();
        let run = self.run.clone();
        self.service.inner.state_change_runs.spawn(async move {
            let release = service.tell_run(&node, &run, StateChangeRunStep::Release);
            // A node that turns off needs to tell nobody: its peers see its process end, and
            // forget the runs that process asked for.
            let stopping = &service.inner.drain_support_shutdown;
            stopping.run_until_cancelled(release).await;
        });
    }
}

impl SessionServiceImpl {
    /// Tells `node` what becomes of `run`, until the node took it. A node that is not live is told
    /// once it is back: the same process may still have the run.
    async fn tell_run(
        &self,
        node: &ClusterNodeName,
        run: &CoordinationIdentity,
        step: StateChangeRunStep,
    ) {
        let interconnect = &self.inner.interconnect;
        let request = StateChangeRunStepRequest {
            run: run.clone(),
            step,
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let delivery = interconnect
                .retry::<StateChangeRunStepRequest>(node)
                .until_answered(|| interconnect.request(node, request.clone()));
            let Err(error) = delivery.await else {
                return;
            };
            if RetryEnd::of(&error) == Some(RetryEnd::MemberLeft) {
                interconnect.target_returned(node).await;
                continue;
            }
            warn!(
                %node,
                %run,
                request = StateChangeRunStepRequest::NAME,
                error = %format_args!("{error:#}"),
                "a node could not be told what becomes of its run of a state change"
            );
            return;
        }
    }
}

#[cfg(test)]
#[path = "peer_tests.rs"]
mod tests;
