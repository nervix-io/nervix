//! Consensus membership and stream controls exposed to the fault harness.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Membership interruption, follower answer delays, append controls, proposal refusals,
//!   withheld elections, held applications and observations of running nodes' consensus and
//!   admission verdicts.
//! - **Depends on.** The harness's shared probe registry, gossip observations and node identities.
//! - **Must not know.** Plexus, graph placement, runtime state or Raft retry policy.

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_consensus::{CommandWrite, LicensingWrite, Proposer};
use nervix_models::{AdmissionVerdicts, ClusterNodeName, CommandExecutionReference};

use super::FaultInjection;
use crate::cluster::ClusterHandle;

impl FaultInjection {
    /// Releases the node's observations when it stops, or when the harness reaps its task.
    pub fn unregister_consensus(&self, node: &ClusterNodeName) {
        if let Some(mut state) = self.inner.consensus_probes.get_mut(node) {
            state.probe = None;
            state.admission_gossip = None;
        }
    }

    pub(crate) fn register_admission_gossip(&self, node: ClusterNodeName, cluster: &ClusterHandle) {
        self.inner
            .consensus_probes
            .entry(node)
            .or_default()
            .admission_gossip = Some(cluster.observe_admission_gossip());
    }

    /// The verdicts that reached `observer` from `publisher` through the running gossip service.
    pub async fn gossiped_admission_verdicts(
        &self,
        observer: &ClusterNodeName,
        publisher: &ClusterNodeName,
    ) -> Option<AdmissionVerdicts> {
        let gossip = self
            .inner
            .consensus_probes
            .get(observer)?
            .admission_gossip
            .clone()?;
        gossip.from(publisher).await
    }

    /// Arm `node`'s next licensing `write`, which may also be a future leader's, before leadership
    /// moves to it.
    pub async fn refuse_next_licensing_write_as_lapsed_lease(
        &self,
        node: &ClusterNodeName,
        write: LicensingWrite,
    ) {
        let probe = {
            let state = self.inner.consensus_probes.entry(node.clone()).or_default();
            state.test_probe.clone()
        };
        probe
            .refuse_next_licensing_write_as_lapsed_lease(write)
            .await;
    }

    pub async fn licensing_write_refused_as_lapsed_lease(
        &self,
        node: &ClusterNodeName,
        write: LicensingWrite,
    ) -> bool {
        let probe = {
            let state = self
                .inner
                .consensus_probes
                .get(node)
                .verified("the harness registered this node before observing consensus");
            state.test_probe.clone()
        };
        probe.licensing_write_refused_as_lapsed_lease(write).await
    }

    /// Refuse the same proposal once before the refusal visible to the scenario's witness.
    pub async fn refuse_licensing_write_after_unobserved_lapse(
        &self,
        node: &ClusterNodeName,
        write: LicensingWrite,
    ) {
        let probe = {
            let state = self.inner.consensus_probes.entry(node.clone()).or_default();
            state.test_probe.clone()
        };
        probe
            .refuse_licensing_write_after_unobserved_lapse(write)
            .await;
    }

    /// Hold back `node`'s application of the next committed licensing `write`, and with it of
    /// everything the log holds after it, before leadership moves to the node.
    pub fn hold_next_licensing_application(&self, node: &ClusterNodeName, write: LicensingWrite) {
        let state = self.inner.consensus_probes.entry(node.clone()).or_default();
        state.test_probe.hold_next_licensing_application(write);
    }

    /// Whether `node` holds back its application of a committed licensing `write`.
    pub fn holds_licensing_application(
        &self,
        node: &ClusterNodeName,
        write: LicensingWrite,
    ) -> bool {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before observing consensus");
        state.test_probe.holds_licensing_application(write)
    }

    /// Hold back `node`'s application of `reference`'s committed `write` the same way.
    pub fn hold_command_application(
        &self,
        node: &ClusterNodeName,
        reference: CommandExecutionReference,
        write: CommandWrite,
    ) {
        let state = self.inner.consensus_probes.entry(node.clone()).or_default();
        state.test_probe.hold_command_application(reference, write);
    }

    /// Whether `node` holds back its application of `reference`'s committed `write`.
    pub fn holds_command_application(
        &self,
        node: &ClusterNodeName,
        reference: &CommandExecutionReference,
        write: CommandWrite,
    ) -> bool {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before observing consensus");
        state.test_probe.holds_command_application(reference, write)
    }

    /// Let `node` apply the entry it holds back and everything after it.
    pub fn release_held_application(&self, node: &ClusterNodeName) {
        let state = self.inner.consensus_probes.entry(node.clone()).or_default();
        state.test_probe.release_held_application();
    }

    /// Release every held application, so no node's state machine waits behind its shutdown.
    pub fn release_all_held_applications(&self) {
        for probe in self.consensus_test_probes() {
            probe.release_held_application();
        }
    }

    /// Interrupt a promotion on whichever current node leads, after its joint entry applies.
    pub async fn interrupt_voter_promotion(&self, joining: ClusterNodeName) {
        for probe in self.consensus_test_probes() {
            nervix_primitives::task::consume_budget().await;
            probe.interrupt_voter_promotion(joining.clone()).await;
        }
    }

    pub async fn interrupted_membership(
        &self,
        joining: &ClusterNodeName,
    ) -> Option<nervix_consensus::InterruptedMembership> {
        for probe in self.consensus_test_probes() {
            nervix_primitives::task::consume_budget().await;
            if let Some(witness) = probe.interrupted_membership(joining).await {
                return Some(witness);
            }
        }
        None
    }

    pub fn set_consensus_heartbeat_response_delay(&self, node: &ClusterNodeName, delay: Duration) {
        let state = self.inner.consensus_probes.entry(node.clone()).or_default();
        state.test_probe.set_heartbeat_response_delay(delay);
    }

    pub fn delayed_consensus_heartbeat_requests(&self, node: &ClusterNodeName) -> u64 {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before observing delayed heartbeats");
        state.test_probe.delayed_heartbeat_requests()
    }

    /// Keeps the running `node` from starting an election, its pre-vote included, until
    /// [`Self::allow_consensus_elections`].
    pub fn withhold_consensus_elections(&self, node: &ClusterNodeName) {
        self.running_proposer(node).withhold_elections();
    }

    /// Lets the running `node` start elections again.
    pub fn allow_consensus_elections(&self, node: &ClusterNodeName) {
        self.running_proposer(node).allow_elections();
    }

    fn running_proposer(&self, node: &ClusterNodeName) -> Proposer {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before controlling its elections");
        state
            .probe
            .as_ref()
            .verified("the harness started this node before controlling its elections")
            .proposer
            .clone()
    }

    /// Arm one data submission on the future leader, before transferring leadership to it.
    pub async fn fail_next_append_submission(
        &self,
        node: &ClusterNodeName,
        target: ClusterNodeName,
    ) {
        let test_probe = {
            let state = self.inner.consensus_probes.entry(node.clone()).or_default();
            state.test_probe.clone()
        };
        test_probe.fail_next_append_submission(target).await;
    }

    pub async fn append_submission_failure(
        &self,
        node: &ClusterNodeName,
    ) -> Option<nervix_consensus::AppendSubmissionFailure> {
        let test_probe = {
            let state = self.inner.consensus_probes.get(node)?;
            state.test_probe.clone()
        };
        test_probe.append_submission_failure().await
    }

    pub fn consensus_append_stream_attempt_count(
        &self,
        node: &ClusterNodeName,
        target: &ClusterNodeName,
    ) -> u64 {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before observing consensus");
        let _running_probe = state
            .probe
            .as_ref()
            .verified("the harness started this node before observing consensus");
        state.test_probe.append_stream_attempt_count(target)
    }

    pub fn consensus_replication_attempt_count(
        &self,
        node: &ClusterNodeName,
        target: &ClusterNodeName,
    ) -> u64 {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .verified("the harness registered this node before observing consensus");
        let _running_probe = state
            .probe
            .as_ref()
            .verified("the harness started this node before observing consensus");
        state.test_probe.replication_attempt_count(target)
    }
}
