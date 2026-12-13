//! Judging, while this node leads, which members' recorded runs are lost.
//!
//! Layer: control plane.
//! - **Owns.** Recording the verdicts this node's own probes call for and withdrawing the ones they
//!   refute, and the cadence at which it judges again.
//! - **Depends on.** The consensus proposer, the cluster handle's run probes and the wall clock.
//! - **Must not know.** Gossip, schedules, what a verdict moves, or how a probe travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the leader's node loss judgement")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_consensus::{ConsensusError, LeaderTenure, Proposer};
use nervix_interconnect::LossRuling;
use nervix_models::ClusterNodeIdentity;
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    task::{self, JoinHandle},
    time::{sleep, sleep_until},
};
use tracing::{info, warn};

use super::domain_clock::current_timestamp;
use crate::cluster::ClusterHandle;

/// The task that keeps the recorded verdicts in step with this node's probes while it leads.
pub(super) struct NodeLossJudge {
    pub(super) proposer: Proposer,
    pub(super) cluster: Arc<ClusterHandle>,
    /// How long the judge waits for a probe or a change of a run's standing before it judges
    /// again, which is what notices a change of leadership or of the recorded members.
    pub(super) cadence: Duration,
    pub(super) shutdown: CancellationToken,
}

impl NodeLossJudge {
    pub(super) fn spawn(self) -> JoinHandle<()> {
        task::spawn(async move { self.run().await })
    }

    async fn run(&self) {
        let mut probes = self.cluster.subscribe_run_probes();
        loop {
            task::consume_budget().await;
            // Marked seen before judging, so a probe that ends while the judge waits on a commit
            // wakes the wait below.
            drop(probes.borrow_and_update());
            if self
                .shutdown
                .run_until_cancelled(self.judge())
                .await
                .is_none()
            {
                return;
            }
            let next_transition = self.cluster.next_run_transition();
            nervix_primitives::select! {
                _ = self.shutdown.cancelled() => return,
                changed = probes.changed() => changed.assured(
                    "the cluster handle retains its run probes for its lifetime",
                ),
                _ = async {
                    match next_transition {
                        Some(transition) => nervix_primitives::declare_timer!(silence, "Wake at the instant a run's standing changes by silence", sleep_until(transition)).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Safety-net cadence that \"notices a change of leadership or of the recorded members\". https://app.clickup.com/t/86bd9gp8d", sleep(self.cadence)) => {}
            }
        }
    }

    /// Proposes every change to the recorded verdicts that this node's probes call for, if it leads.
    async fn judge(&self) {
        let Some(led) = self.proposer.led_members().await else {
            return;
        };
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
                (LossRuling::Record | LossRuling::Withdraw, Err(error)) => warn!(
                    node = %run.node_id(),
                    incarnation = run.incarnation().get(),
                    ?ruling,
                    error = %format_args!("{error:#}"),
                    "could not change the recorded verdict about a node's run; judging it again"
                ),
            }
        }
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
