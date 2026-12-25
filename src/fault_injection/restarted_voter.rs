//! Holding a restarted voter's first relayed heartbeat while its leader schedules, and telling a
//! restart fixture when a leader of the restarted cluster has judged every voter.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** A receiver-scoped heartbeat freeze, the fixture's reconciliation start gate, a
//!   one-shot scheduling barrier, and when a restarted leader's probes decided about every voter.
//! - **Depends on.** Typed node identities and the fault harness's existing pause primitive.
//! - **Must not know.** Schedules, runtime state, or the gossip failure detector's decisions.

use std::collections::BTreeSet;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeIdentity, ClusterNodeName};
use nervix_primitives::sync::{Arc, atomic::Ordering, watch};

use super::{FaultInjection, TestPause};

#[derive(Debug)]
pub(super) struct RelayedVoterGossip {
    voter: ClusterNodeName,
    first_heartbeat: watch::Sender<Option<CapturedHeartbeat>>,
    reconciliation: Arc<TestPause>,
    scheduling: Arc<TestPause>,
}

#[derive(Debug, Clone)]
struct CapturedHeartbeat {
    identity: ClusterNodeIdentity,
    heartbeat: u64,
}

/// Whether a restart fixture waits for a leader of the restarted cluster to judge every voter, and
/// whether one has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RestartedVoterJudgement {
    /// No restart fixture waits for it.
    Unarmed,
    /// A fixture armed the wait after every node stopped, and no leader has judged every voter yet.
    Awaited,
    /// The probes of a leader of the restarted cluster decided about every voter: each answered, or
    /// stayed silent for the whole node-unavailability timeout.
    Reached,
}

impl FaultInjection {
    /// Arm only after every node has stopped, so each gossip process starts with no samples.
    pub fn hold_restarted_voter_heartbeat(
        &self,
        observer: ClusterNodeName,
        voter: ClusterNodeName,
    ) {
        self.inner.relayed_voter_gossip.insert(
            observer,
            RelayedVoterGossip {
                voter,
                first_heartbeat: watch::channel(None).0,
                reconciliation: Arc::new(TestPause::default()),
                scheduling: Arc::new(TestPause::default()),
            },
        );
    }

    pub(crate) fn relayed_voter_gossip_exchange_is_blocked(
        &self,
        sender: &ClusterNodeName,
        receiver: &ClusterNodeName,
    ) -> bool {
        for (observer, peer) in [(sender, receiver), (receiver, sender)] {
            if let Some(fault) = self.inner.relayed_voter_gossip.get(observer)
                && &fault.voter == peer
            {
                return true;
            }
        }
        false
    }

    pub(crate) fn freeze_relayed_voter_heartbeat(
        &self,
        observer: &ClusterNodeName,
        identity: ClusterNodeIdentity,
        heartbeat: u64,
    ) -> u64 {
        let Some(fault) = self.inner.relayed_voter_gossip.get(observer) else {
            return heartbeat;
        };
        if identity.node_id() != &fault.voter {
            return heartbeat;
        }
        fault.first_heartbeat.send_if_modified(|captured| {
            if captured.is_some() {
                return false;
            }
            *captured = Some(CapturedHeartbeat {
                identity,
                heartbeat,
            });
            true
        });
        // The fixture restarts each voter once and never substitutes a different process.
        fault
            .first_heartbeat
            .borrow()
            .as_ref()
            .verified("the first matching heartbeat was installed above")
            .heartbeat
    }

    pub(crate) async fn wait_for_initial_voter_heartbeat_if_armed(
        &self,
        observer: &ClusterNodeName,
    ) {
        let (mut heartbeat, reconciliation) = {
            let Some(fault) = self.inner.relayed_voter_gossip.get(observer) else {
                return;
            };
            (
                fault.first_heartbeat.subscribe(),
                fault.reconciliation.clone(),
            )
        };
        reconciliation.wait_until_released().await;
        heartbeat
            .wait_for(Option::is_some)
            .await
            .assured("the armed restart fixture retains its heartbeat sender through scheduling");
    }

    /// Starts the observer's reconciliation only after the fixture has established its leadership,
    /// while the other voters' startup and policy discovery remain free to progress.
    pub fn begin_relayed_voter_reconciliation(&self, observer: &ClusterNodeName) {
        self.inner
            .relayed_voter_gossip
            .get(observer)
            .verified("the restart fixture armed this observer before starting its nodes")
            .reconciliation
            .release();
    }

    /// Pauses the observer's first scheduling pass that runs while its gossip marks the relayed
    /// voter among `dead_nodes`, before the pass decides anything.
    pub(crate) async fn pause_relayed_voter_scheduling_if_armed(
        &self,
        observer: &ClusterNodeName,
        dead_nodes: &BTreeSet<ClusterNodeName>,
    ) {
        let pause = {
            let Some(fault) = self.inner.relayed_voter_gossip.get(observer) else {
                return;
            };
            let first_heartbeat = fault.first_heartbeat.borrow();
            let Some(captured) = first_heartbeat.as_ref() else {
                return;
            };
            if !dead_nodes.contains(captured.identity.node_id()) {
                return;
            }
            fault.scheduling.clone()
        };
        if pause.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        pause.reach();
        pause.wait_until_released().await;
    }

    pub(crate) fn finish_relayed_voter_scheduling(&self, observer: &ClusterNodeName) {
        if let Some(fault) = self.inner.relayed_voter_gossip.get(observer)
            && fault.scheduling.claimed.load(Ordering::Acquire)
        {
            fault.scheduling.mark_delivered();
        }
    }

    pub async fn wait_for_relayed_voter_scheduling(&self, observer: &ClusterNodeName) {
        let pause = self.relayed_voter_scheduling(observer);
        pause.wait_until_reached().await;
    }

    pub async fn release_relayed_voter_scheduling(&self, observer: &ClusterNodeName) {
        let pause = self.relayed_voter_scheduling(observer);
        pause.release();
        pause.wait_until_delivered().await;
        self.inner.relayed_voter_gossip.remove(observer);
        self.inner.gossip_links.send_modify(|_| {});
    }

    /// Arm only after every node has stopped, so the judgement a fixture waits for belongs to a
    /// leader of the restarted cluster, not to a process that ran before the restart.
    pub fn await_restarted_voter_judgement(&self) {
        self.inner
            .restarted_voter_judgement
            .send_replace(RestartedVoterJudgement::Awaited);
    }

    /// Records that the probes of this process, leading, decided about every voter. A pass reaches
    /// this only then, and its automatic scheduling may fail work over from any later pass.
    pub(crate) fn end_restarted_voter_judgement(&self) {
        self.inner
            .restarted_voter_judgement
            .send_if_modified(|judgement| {
                let RestartedVoterJudgement::Awaited = *judgement else {
                    return false;
                };
                *judgement = RestartedVoterJudgement::Reached;
                true
            });
    }

    /// Waits until a leader of the restarted cluster has judged every voter.
    pub async fn wait_for_restarted_voter_judgement(&self) {
        let mut judgement = self.inner.restarted_voter_judgement.subscribe();
        judgement
            .wait_for(|judgement| *judgement == RestartedVoterJudgement::Reached)
            .await
            .assured("the fault state holds the judgement sender for as long as a waiter does");
    }

    fn relayed_voter_scheduling(&self, observer: &ClusterNodeName) -> Arc<TestPause> {
        let fault = self
            .inner
            .relayed_voter_gossip
            .get(observer)
            .verified("the restart fixture armed this observer before starting its nodes");
        fault.scheduling.clone()
    }
}
