//! Judging, while this node leads, which members' recorded runs are lost.
//!
//! Layer: control plane.
//! - **Owns.** Recording the verdicts this node's own probes call for and withdrawing the ones they
//!   refute, judging again when its inputs change, and holding every proposal after consensus
//!   refused one for a cause that only its own progress or a new leadership or membership clears.
//! - **Depends on.** The consensus proposer, the cluster handle's run probes, the wall clock and
//!   the node's metrics.
//! - **Must not know.** Gossip, schedules, what a verdict moves, or how a probe travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the leader's node loss judgement")
)]

use meticulous::ResultExt as _;
use nervix_consensus::{
    ConsensusError, LeaderTenure, PlacementProposalBlock, PlacementProposalProgress, Proposer,
    RaftTopologyWatcher,
};
use nervix_interconnect::{LossRuling, RunProbes};
use nervix_models::ClusterNodeIdentity;
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    task::{self, JoinHandle},
    time::{Instant, sleep_until},
};
use tracing::{info, warn};

use super::domain_clock::current_timestamp;
use crate::{
    cluster::ClusterHandle,
    metrics::{NodeLossProposalOutcome, NodeLossRuling, RuntimeMetrics},
};

/// The task that keeps the recorded verdicts in step with this node's probes while it leads.
pub(super) struct NodeLossJudge {
    pub(super) proposer: Proposer,
    pub(super) cluster: Arc<ClusterHandle>,
    pub(super) metrics: RuntimeMetrics,
    pub(super) shutdown: CancellationToken,
}

impl NodeLossJudge {
    pub(super) fn spawn(self) -> JoinHandle<()> {
        task::spawn(async move { self.run().await })
    }

    async fn run(&self) {
        // Subscribed before the first judgement reads any of them.
        let mut wakes = JudgeWakes {
            probes: self.cluster.subscribe_run_probes(),
            placement: self.proposer.subscribe_placement_inputs(),
            topology: self.proposer.subscribe_topology(),
            refusals: self.proposer.subscribe_placement_proposal_progress(),
        };
        wakes
            .judge_until_stopped(
                &self.shutdown,
                || self.cluster.next_run_transition(),
                || self.judge(),
            )
            .await;
    }

    /// Proposes every change to the recorded verdicts that this node's probes call for, if it
    /// leads. Returns what refused a proposal when consensus refused one for a cause that refuses
    /// every proposal alike: a lease this leader could not confirm, or a retained log without room.
    /// The judge then proposes nothing more until that clears.
    async fn judge(&self) -> Option<PlacementProposalBlock> {
        let led = self.proposer.led_members().await?;
        for (node, member) in led.members() {
            task::consume_budget().await;
            let Some(incarnation) = member.run else {
                continue;
            };
            let run = ClusterNodeIdentity::new(node.clone(), incarnation);
            let Some(ruling) = self.cluster.loss_ruling(&run, member.loss.is_some()) else {
                continue;
            };
            let proposed = self.propose(ruling, &run, led.tenure()).await;
            self.record_proposal(ruling, &proposed);
            match (ruling, proposed) {
                (LossRuling::Record, Ok(())) => warn!(
                    node = %run.node_id(),
                    incarnation = run.incarnation().get(),
                    term = led.tenure().term(),
                    "recorded a node's run lost: its health probes failed for the whole \
                     unavailability timeout"
                ),
                (LossRuling::Withdraw, Ok(())) => info!(
                    node = %run.node_id(),
                    incarnation = run.incarnation().get(),
                    term = led.tenure().term(),
                    "withdrew the verdict that a node's run is lost: it answers health probes again"
                ),
                (LossRuling::Record | LossRuling::Withdraw, Err(error)) => {
                    // Any other refusal clears with what the judge waits on between judgements: a
                    // new term or membership with topology, another run with the placement inputs.
                    let Some(block) = PlacementProposalBlock::for_error(error.current_context())
                    else {
                        warn!(
                            node = %run.node_id(),
                            incarnation = run.incarnation().get(),
                            ?ruling,
                            error = %format_args!("{error:#}"),
                            "could not change the recorded verdict about a node's run"
                        );
                        continue;
                    };
                    warn!(
                        node = %run.node_id(),
                        incarnation = run.incarnation().get(),
                        ?ruling,
                        error = %format_args!("{error:#}"),
                        "could not change the recorded verdict about a node's run; proposing again \
                         once consensus can take a write, or leadership or membership changes"
                    );
                    return Some(block);
                }
            }
        }
        None
    }

    /// Counts one proposal by its ruling and how consensus answered it.
    fn record_proposal(
        &self,
        ruling: LossRuling,
        proposed: &error_stack::Result<(), ConsensusError>,
    ) {
        let ruling = match ruling {
            LossRuling::Record => NodeLossRuling::Record,
            LossRuling::Withdraw => NodeLossRuling::Withdraw,
        };
        let outcome = match proposed {
            Ok(()) => NodeLossProposalOutcome::Applied,
            Err(_) => NodeLossProposalOutcome::Refused,
        };
        self.metrics.record_node_loss_proposal(ruling, outcome);
    }

    async fn propose(
        &self,
        ruling: LossRuling,
        run: &ClusterNodeIdentity,
        tenure: &LeaderTenure,
    ) -> error_stack::Result<(), ConsensusError> {
        match ruling {
            LossRuling::Record => {
                self.proposer
                    .record_node_loss(run.clone(), current_timestamp(), tenure.clone())
                    .await
            }
            LossRuling::Withdraw => {
                self.proposer
                    .withdraw_node_loss(run.clone(), tenure.clone())
                    .await
            }
        }
    }
}

/// Leadership and membership, as the judge follows them.
trait TopologyChanges {
    /// Resolves once leadership or membership changes, with `false` once consensus stopped.
    fn topology_changed(&mut self) -> impl Future<Output = bool> + Send;
}

impl TopologyChanges for RaftTopologyWatcher {
    fn topology_changed(&mut self) -> impl Future<Output = bool> + Send {
        self.changed()
    }
}

/// The consensus progress that can clear a refused proposal.
trait RefusalProgress {
    /// Observes consensus before an attempt, so progress during the attempt counts.
    fn observe_before_attempt(&mut self);

    /// Resolves once consensus made progress that can clear `block`, or another node leads, with
    /// `false` once consensus stopped.
    fn refusal_cleared(
        &mut self,
        block: PlacementProposalBlock,
    ) -> impl Future<Output = bool> + Send;
}

impl RefusalProgress for PlacementProposalProgress {
    fn observe_before_attempt(&mut self) {
        self.before_attempt();
    }

    fn refusal_cleared(
        &mut self,
        block: PlacementProposalBlock,
    ) -> impl Future<Output = bool> + Send {
        self.changed(block)
    }
}

/// What the judge waits on between two judgements, subscribed before the first one reads any of
/// it: the inputs of a ruling, which are the run probes and the committed placement inputs beside
/// the next silence transition a judgement reads; leadership and membership; and the consensus
/// progress that can clear a refused proposal.
struct JudgeWakes<T, R> {
    probes: watch::Receiver<RunProbes>,
    placement: watch::Receiver<u64>,
    topology: T,
    refusals: R,
}

impl<T: TopologyChanges, R: RefusalProgress> JudgeWakes<T, R> {
    /// Judges, then waits for what that judgement calls for, until `shutdown` or an input ends.
    /// `next_transition` reads when the standing of a run next changes by silence, and `judge`
    /// proposes what the probes call for and returns what refused a proposal when that refusal
    /// holds every proposal.
    async fn judge_until_stopped<J>(
        &mut self,
        shutdown: &CancellationToken,
        next_transition: impl Fn() -> Option<Instant>,
        mut judge: impl FnMut() -> J,
    ) where
        J: Future<Output = Option<PlacementProposalBlock>>,
    {
        loop {
            task::consume_budget().await;
            // Marked seen before judging, so a probe that ends while the judge waits on a commit
            // wakes the wait below.
            drop(self.probes.borrow_and_update());
            drop(self.placement.borrow_and_update());
            self.refusals.observe_before_attempt();
            let silence = next_transition();
            let Some(refused) = shutdown.run_until_cancelled(judge()).await else {
                return;
            };
            let open = match refused {
                Some(block) => self.until_refusal_can_clear(shutdown, block).await,
                None => self.until_inputs_change(shutdown, silence).await,
            };
            if !open {
                return;
            }
        }
    }

    /// After a refusal, waits for consensus progress that can clear `block` or for a new
    /// leadership or membership. A probe result, a committed placement input or a silence
    /// transition changes only what the judge would propose, and every proposal would be refused
    /// for the same cause, so none of them wakes it: the next judgement reads them as they stand by
    /// then. False once `shutdown` begins or consensus stops.
    async fn until_refusal_can_clear(
        &mut self,
        shutdown: &CancellationToken,
        block: PlacementProposalBlock,
    ) -> bool {
        nervix_primitives::select! {
            _ = shutdown.cancelled() => false,
            changed = self.topology.topology_changed() => changed,
            cleared = self.refusals.refusal_cleared(block) => cleared,
        }
    }

    /// Waits for any change of what the judge judges by: a probe result, a committed placement
    /// input, the `silence` transition, or a new leadership or membership. False once `shutdown`
    /// begins or consensus stops.
    async fn until_inputs_change(
        &mut self,
        shutdown: &CancellationToken,
        silence: Option<Instant>,
    ) -> bool {
        nervix_primitives::select! {
            _ = shutdown.cancelled() => false,
            changed = self.probes.changed() => {
                changed.assured("the cluster handle retains its run probes for its lifetime");
                true
            }
            changed = self.topology.topology_changed() => changed,
            changed = self.placement.changed() => changed.is_ok(),
            () = until_silence_transition(silence) => true,
        }
    }
}

/// Sleeps until `transition`, the instant the standing of a run next changes by silence, or forever
/// without one.
pub(in crate::application) async fn until_silence_transition(transition: Option<Instant>) {
    let Some(transition) = transition else {
        return std::future::pending().await;
    };
    nervix_primitives::declare_timer!(
        silence,
        "Wake at the instant a run's standing changes by silence",
        sleep_until(transition)
    )
    .await;
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "node_loss_shuttle_tests.rs"]
mod shuttle_tests;
