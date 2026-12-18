//! Holding and refusing domain clock work: progress before delivery, a mapping's initial elapsed
//! wall time, a leader's authority proposals, an authority's installation of a clock and the clock
//! an emitter reads.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Domain- and node-scoped holds of an authority's progress before its delivery, a
//!   domain's initial elapsed wall time, node-scoped refusals of an authority proposal, and through
//!   its submodules the holds of an authority about to install a clock and the withdrawal of the
//!   clock a running emitter reads.
//! - **Depends on.** Typed domain and node names, the test consensus probe and pause primitive.
//! - **Must not know.** Authority selection or how the runtime installs a clock.

mod authority_installation;
mod emitter_clock;

use std::time::Duration;

use ahash::RandomState;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{ConsensusError, Proposer, WritableTenure};
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainName};
use nervix_primitives::{
    collections::DashMap,
    sync::{
        Arc, CancellationToken,
        atomic::{AtomicUsize, Ordering},
    },
};

use super::{FaultInjection, TestPause};

/// The state of the scenarios that hold a clock authority before it installs a domain's clock, or
/// withdraw the clock a running emitter reads and install it again.
#[derive(Debug, Default)]
pub(super) struct DomainClockHooks {
    /// The clock each running emitter bound, by emitter name.
    emitter_clocks: DashMap<String, emitter_clock::EmitterClock, RandomState>,
    /// Domain-scoped holds of the clock controller about to install a domain's clock.
    authority_installations: authority_installation::ClockAuthorityInstallationHolds,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct DomainClockProgressPausePoint {
    domain: String,
    node: Option<ClusterNodeName>,
}

fn departed_clock_owner() -> ClusterNodeName {
    ClusterNodeName::parse("departed-clock")
        .assured("the fixture uses a valid node name distinct from the cluster's nodes")
}

/// Counts a node's clock proposals and holds the first so a network fault can reach Raft.
#[derive(Debug, Default)]
pub struct ClockAuthorityProposalProbe {
    first: TestPause,
    attempts: AtomicUsize,
}

impl ClockAuthorityProposalProbe {
    pub async fn wait_until_first_proposal(&self) {
        self.first.wait_until_reached().await;
    }

    pub fn release_first_proposal(&self) {
        self.first.release();
    }

    pub async fn wait_until_lease_refusal(&self) {
        self.first.wait_until_delivered().await;
    }

    pub fn attempts(&self) -> usize {
        self.attempts.load(Ordering::Relaxed)
    }

    pub(crate) async fn proposing(&self) {
        if self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
            self.first.reach();
            self.first.wait_until_released().await;
        }
    }

    pub(crate) fn lease_refused(&self) {
        self.first.mark_delivered();
    }
}

impl FaultInjection {
    fn clock_proposer(&self, node: &ClusterNodeName) -> Proposer {
        let state = self
            .inner
            .consensus_probes
            .get(node)
            .assured("the test node registered its consensus probe");
        state
            .probe
            .as_ref()
            .assured("the test node still runs consensus")
            .proposer
            .clone()
    }

    pub fn probe_clock_authority_proposals(
        &self,
        node: &ClusterNodeName,
    ) -> Arc<ClockAuthorityProposalProbe> {
        let probe = Arc::new(ClockAuthorityProposalProbe::default());
        self.inner
            .clock_authority_proposal_probes
            .insert(node.clone(), probe.clone());
        probe
    }

    pub(crate) fn clock_authority_proposal_probe(
        &self,
        node: &ClusterNodeName,
    ) -> Option<Arc<ClockAuthorityProposalProbe>> {
        self.inner
            .clock_authority_proposal_probes
            .get(node)
            .map(|probe| probe.value().clone())
    }

    pub fn current_clock_write_lease(&self, node: &ClusterNodeName) -> Option<WritableTenure> {
        self.clock_proposer(node).current_writable_tenure()
    }

    pub async fn wait_for_clock_write_lease(
        &self,
        node: &ClusterNodeName,
    ) -> error_stack::Result<WritableTenure, ConsensusError> {
        self.clock_proposer(node).wait_for_writable_tenure().await
    }

    /// Records an absent owner so the clock reconciler owes a move on an otherwise settled cluster.
    pub async fn assign_clock_to_departed_node(
        &self,
        leader: &ClusterNodeName,
        domain: DomainName,
    ) -> error_stack::Result<(), nervix_consensus::ConsensusError> {
        let proposer = self.clock_proposer(leader);
        let state = proposer.current_runtime_state().await;
        let start_version = state
            .domains
            .get(&domain)
            .assured("the scenario created and started this paced domain")
            .start_version;
        let authority = state
            .domain_clock_authorities
            .get(&domain)
            .assured("starting the paced domain recorded its clock authority")
            .clone();
        let departed =
            ClusterNodeIdentity::new(departed_clock_owner(), ClusterNodeIncarnation::new(1));
        proposer
            .reconcile_domain_clock_authority(domain, start_version, authority, Some(departed))
            .await
    }

    /// Observes the committed replacement of the absent owner before the public client reads time.
    pub async fn wait_for_live_clock_owner(&self, node: &ClusterNodeName, domain: &DomainName) {
        let observer = {
            let state = self.inner.consensus_probes.get(node);
            let Some(state) = state else {
                panic!("the test node '{node}' has no consensus probe");
            };
            let Some(probe) = &state.probe else {
                panic!("the test node '{node}' stopped before observing the clock");
            };
            probe.observer.clone()
        };
        let departed = departed_clock_owner();
        let mut changes = observer.subscribe_domains();
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = observer.current_runtime_state().await;
            if let Some(authority) = state.domain_clock_authorities.get(domain)
                && let Some(owner) = authority.owner()
                && owner.node_id() != &departed
            {
                return;
            }
            changes
                .changed()
                .await
                .assured("the observer keeps the live node's domain sender");
        }
    }

    pub fn pause_domain_clock_progress(&self, domain: impl Into<String>) {
        self.inner.domain_clock_progress_pauses.insert(
            DomainClockProgressPausePoint {
                domain: domain.into().to_ascii_lowercase(),
                node: None,
            },
            Arc::new(TestPause::default()),
        );
    }

    pub fn set_domain_clock_initial_elapsed(&self, domain: DomainName, elapsed: Duration) {
        self.inner
            .domain_clock_initial_elapsed
            .insert(domain, elapsed);
    }

    pub(crate) fn take_domain_clock_initial_elapsed(
        &self,
        domain: &DomainName,
    ) -> Option<Duration> {
        let (_, elapsed) = self.inner.domain_clock_initial_elapsed.remove(domain)?;
        Some(elapsed)
    }

    pub fn pause_domain_clock_progress_on(&self, domain: impl Into<String>, node: ClusterNodeName) {
        self.inner.domain_clock_progress_pauses.insert(
            DomainClockProgressPausePoint {
                domain: domain.into().to_ascii_lowercase(),
                node: Some(node),
            },
            Arc::new(TestPause::default()),
        );
    }

    pub async fn wait_for_domain_clock_progress_pause(&self, domain: &str) {
        let point = DomainClockProgressPausePoint {
            domain: domain.to_ascii_lowercase(),
            node: None,
        };
        let pause = self.domain_clock_progress_pause(&point);
        pause.wait_until_reached().await;
    }

    pub async fn wait_for_domain_clock_progress_pause_on(
        &self,
        domain: &str,
        node: &ClusterNodeName,
    ) {
        let point = DomainClockProgressPausePoint {
            domain: domain.to_ascii_lowercase(),
            node: Some(node.clone()),
        };
        let pause = self.domain_clock_progress_pause(&point);
        pause.wait_until_reached().await;
    }

    pub async fn release_domain_clock_progress(&self, domain: &str) {
        let point = DomainClockProgressPausePoint {
            domain: domain.to_ascii_lowercase(),
            node: None,
        };
        let pause = self.domain_clock_progress_pause(&point);
        pause.release();
        pause.wait_until_delivered().await;
        self.inner.domain_clock_progress_pauses.remove(&point);
    }

    pub async fn release_domain_clock_progress_on(&self, domain: &str, node: &ClusterNodeName) {
        let point = DomainClockProgressPausePoint {
            domain: domain.to_ascii_lowercase(),
            node: Some(node.clone()),
        };
        let pause = self.domain_clock_progress_pause(&point);
        pause.release();
        pause.wait_until_delivered().await;
        self.inner.domain_clock_progress_pauses.remove(&point);
    }

    pub fn release_all_domain_clock_progress(&self) {
        for pause in &self.inner.domain_clock_progress_pauses {
            pause.release();
        }
        self.inner.domain_clock_progress_pauses.clear();
    }

    pub(crate) async fn pause_domain_clock_progress_if_armed(
        &self,
        domain: &DomainName,
        node: &ClusterNodeName,
        shutdown: &CancellationToken,
    ) -> bool {
        let exact = DomainClockProgressPausePoint {
            domain: domain.as_str().to_ascii_lowercase(),
            node: Some(node.clone()),
        };
        let any_node = DomainClockProgressPausePoint {
            domain: domain.as_str().to_ascii_lowercase(),
            node: None,
        };
        let pause = if let Some(pause) = self.inner.domain_clock_progress_pauses.get(&exact) {
            pause.value().clone()
        } else if let Some(pause) = self.inner.domain_clock_progress_pauses.get(&any_node) {
            pause.value().clone()
        } else {
            return false;
        };
        pause.reach();
        nervix_primitives::select! {
            _ = shutdown.cancelled() => false,
            _ = pause.wait_until_released() => true,
        }
    }

    pub(crate) fn mark_domain_clock_progress_delivered(
        &self,
        domain: &DomainName,
        node: &ClusterNodeName,
    ) {
        let exact = DomainClockProgressPausePoint {
            domain: domain.as_str().to_ascii_lowercase(),
            node: Some(node.clone()),
        };
        let any_node = DomainClockProgressPausePoint {
            domain: domain.as_str().to_ascii_lowercase(),
            node: None,
        };
        if let Some(pause) = self
            .inner
            .domain_clock_progress_pauses
            .get(&exact)
            .or_else(|| self.inner.domain_clock_progress_pauses.get(&any_node))
        {
            pause.mark_delivered();
        }
    }

    /// Refuses the next domain-clock authority reconciliation `node` proposes as leader, as Raft
    /// refuses a write from a leader whose quorum has not yet acknowledged its leadership.
    pub fn reject_next_domain_clock_authority_proposal_on(&self, node: ClusterNodeName) {
        self.inner
            .domain_clock_authority_proposal_rejections
            .insert(node, ());
    }

    /// Whether the refusal armed for `node` still waits for that node's next authority proposal.
    pub fn domain_clock_authority_proposal_rejection_is_armed(
        &self,
        node: &ClusterNodeName,
    ) -> bool {
        self.inner
            .domain_clock_authority_proposal_rejections
            .contains_key(node)
    }

    pub(crate) fn take_domain_clock_authority_proposal_rejection(
        &self,
        node: &ClusterNodeName,
    ) -> bool {
        self.inner
            .domain_clock_authority_proposal_rejections
            .remove(node)
            .is_some()
    }

    fn domain_clock_progress_pause(&self, point: &DomainClockProgressPausePoint) -> Arc<TestPause> {
        let Some(pause) = self.inner.domain_clock_progress_pauses.get(point) else {
            panic!("domain clock progress pause for '{point:?}' is not armed");
        };
        pause.value().clone()
    }
}
