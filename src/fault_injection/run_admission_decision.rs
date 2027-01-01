//! Deterministic hold on committing a scheduler run-admission decision, for public scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Which nodes have their leader scheduler admission decision held back after their
//!   local strict quorum read and admission request commit, and waking the leader when released.
//! - **Depends on.** Vocabulary node names and the shared test injector.
//! - **Must not know.** Consensus storage, placement scoring, or runtime execution internals.

use ahash::RandomState;
use nervix_models::ClusterNodeName;
use nervix_primitives::{collections::DashMap, sync::Notify};

use super::FaultInjection;

/// The nodes whose scheduler run-admission decision is currently held back by a test scenario.
#[derive(Debug, Default)]
pub(super) struct HeldRunAdmissionDecisions {
    held: DashMap<ClusterNodeName, (), RandomState>,
    released: Notify,
}

impl FaultInjection {
    /// Holds back the leader's [`CommitRunAdmissionDecision`] for `node` until
    /// [`Self::release_run_admission_decision`].
    pub fn hold_run_admission_decision(&self, node: ClusterNodeName) {
        self.inner
            .held_run_admission_decisions
            .held
            .insert(node, ());
    }

    /// Releases a previously held run-admission decision for `node` and wakes the leader
    /// scheduling loop.
    pub fn release_run_admission_decision(&self, node: &ClusterNodeName) {
        let holds = &self.inner.held_run_admission_decisions;
        holds.held.remove(node);
        holds.released.notify_waiters();
    }

    /// Whether the leader must hold back committing a run-admission decision for `node`.
    pub(crate) fn is_run_admission_decision_held(&self, node: &ClusterNodeName) -> bool {
        self.inner
            .held_run_admission_decisions
            .held
            .contains_key(node)
    }

    /// Resolves when a test releases any held run-admission decision.
    pub(crate) async fn wait_for_run_admission_decision_release(&self) {
        self.inner
            .held_run_admission_decisions
            .released
            .notified()
            .await;
    }
}
