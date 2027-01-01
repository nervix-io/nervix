//! Leader-side publication of run-bound scheduler admission decisions.
//!
//! Layer: control plane.
//! - **Owns.** Evaluating pending [`CommittedRunAdmissionRequest`] entries against the committed
//!   placement, recorded moves, node records, loss verdicts, and live run evidence, rechecking
//!   leader tenure and run eligibility before commit, and proposing fenced
//!   [`ProposeRunAdmissionDecision`] commands to Raft.
//! - **Depends on.** Automatic schedule inputs, member run eligibility, and consensus proposals.
//! - **Must not know.** Runtime graph construction, connector drivers, or gossip wire details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns leader-side run-admission decision publication"
    )
)]

use nervix_consensus::{
    ConsensusConflict, ConsensusError, RunAdmissionDecisionFence, RunAdmissionRefusal,
};
use nervix_models::{
    AuthorizedUnitAssignment, AuthorizedUnitRole, ClusterNodeName, ClusterSchedule, DomainName,
    MovePhase, ProposeRunAdmissionDecision,
};
use tracing::{debug, info, warn};

use super::{
    automatic_schedule::AutomaticSchedulePublication, member_runs::MemberRuns,
    session_service::SessionServiceImpl,
};

impl SessionServiceImpl {
    /// Returns the active committed graphs for leader scheduling. Reuses the published registry
    /// view when present, and falls back to building graphs directly from `current_schedule`
    /// during bootstrap or whole-cluster restart while the leader awaits its own first
    /// run-admission decision.
    pub(super) async fn scheduling_active_graphs(
        &self,
        current_schedule: &ClusterSchedule,
    ) -> Vec<(DomainName, crate::registry::ActiveGraph)> {
        if let Some(registry_view) = self.inner.runtime_admission.registry_view() {
            return registry_view.active_graphs();
        }
        let mut built = Vec::new();
        for (domain, scheduled) in &current_schedule.domains {
            nervix_primitives::task::consume_budget().await;
            match self.committed_graph(&scheduled.schedule) {
                Ok(graph) => built.push((domain.clone(), graph)),
                Err(error) => warn!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to build committed graph during leader bootstrap scheduling"
                ),
            }
        }
        built
    }

    /// Waits until a test releases a held run-admission decision, or pends forever in ordinary
    /// builds.
    pub(super) async fn wait_for_run_admission_decision_release(&self) {
        self.inner
            .runtime
            .fault_injection()
            .wait_for_run_admission_decision_release()
            .await;
    }

    /// Evaluates and commits run-bound scheduler admission decisions for eligible pending requests
    /// in `inputs`.
    ///
    /// Returns `true` if any decision was committed or if commit-time fencing observed changed
    /// inputs so the leader scheduling loop should immediately refresh its snapshot.
    pub(super) async fn reconcile_run_admission_decisions(
        &self,
        inputs: &AutomaticSchedulePublication<'_>,
    ) -> bool {
        let pending = inputs.committed.pending_run_admissions();
        if pending.is_empty() {
            return false;
        }
        let topology = inputs.committed.topology();
        let fence_tenure = inputs.committed.fence();
        let runtime_state = inputs.committed.runtime_state();
        let placement_generation = inputs.committed.placement_generation();
        let basis_log_index = inputs.committed.last_applied_log_index();
        let mut retry_immediately = false;

        for (node, request) in pending {
            nervix_primitives::task::consume_budget().await;
            if self
                .inner
                .runtime
                .fault_injection()
                .is_run_admission_decision_held(node)
            {
                continue;
            }
            if !topology.members().iter().any(|member| member == node) {
                continue;
            }
            let Some(committed_record) = topology.records().get(node) else {
                continue;
            };
            if committed_record.record.identity() != &request.admission.run
                || committed_record.revision != request.node_record_revision
            {
                continue;
            }
            let is_lost_run = topology
                .lost_runs()
                .iter()
                .any(|lost| lost == &request.admission.run);
            let (assigned_units, authorized_clock_domains) = if is_lost_run {
                // A run currently marked lost receives no placed units and no clock-authority
                // grant, and only receives a zero-unit decision after failover has moved all
                // placed units off it so it can still install the post-failover state (dropping
                // moved-away units, holding handed-over hostnames, and observing the cluster's
                // clock authority).
                if !authorized_units_for_node(inputs, node).is_empty() {
                    continue;
                }
                (Vec::new(), Vec::new())
            } else {
                if inputs.member_runs.identity(node) != Some(&request.admission.run)
                    || inputs.member_runs.is_terminating(node)
                {
                    continue;
                }
                let mut clock_domains: Vec<DomainName> =
                    runtime_state.domains.keys().cloned().collect();
                clock_domains.sort();
                (authorized_units_for_node(inputs, node), clock_domains)
            };
            if basis_log_index < request.request_log_index {
                continue;
            }

            // Recheck leader tenure and local run evidence immediately before proposing.
            if self.inner.consensus.current_leader_tenure().as_ref()
                != Some(fence_tenure.leader_tenure())
            {
                return false;
            }
            if !is_lost_run {
                let fresh_evidence = self.run_evidence().await;
                let fresh_runs = MemberRuns::of(topology, &fresh_evidence);
                if fresh_runs.identity(node) != Some(&request.admission.run)
                    || fresh_runs.is_terminating(node)
                {
                    info!(
                        node = %node,
                        admission = %request.admission,
                        "discarded a pending run-admission decision because run eligibility \
                         changed"
                    );
                    continue;
                }
            }

            let assigned_count = assigned_units.len();
            let decision_fence = RunAdmissionDecisionFence {
                leader_tenure: fence_tenure.leader_tenure().clone(),
                expected_placement_generation: placement_generation,
                expected_runtime_revision: runtime_state.revision,
                expected_node_record_revision: request.node_record_revision,
            };
            let proposed = ProposeRunAdmissionDecision {
                admission: request.admission.clone(),
                request_log_index: request.request_log_index,
                scheduler_basis_log_index: basis_log_index,
                runtime_revision: runtime_state.revision,
                placement_generation,
                assigned_units,
                authorized_clock_domains,
            };
            match self
                .inner
                .consensus
                .commit_run_admission_decision(decision_fence, proposed)
                .await
            {
                Ok(()) => {
                    debug!(
                        node = %node,
                        admission = %request.admission,
                        request_log_index = request.request_log_index,
                        scheduler_basis_log_index = basis_log_index,
                        runtime_revision = runtime_state.revision,
                        placement_generation,
                        assigned_units = assigned_count,
                        "committed run-bound scheduler admission decision"
                    );
                    retry_immediately = true;
                }
                Err(error) => {
                    if matches!(
                        error.current_context(),
                        ConsensusError::Conflict(ConsensusConflict::RunAdmission {
                            refusal: RunAdmissionRefusal::InputsChanged,
                        })
                    ) {
                        debug!(
                            node = %node,
                            admission = %request.admission,
                            "run-admission decision fenced by concurrent placement change; \
                             retrying with fresh inputs"
                        );
                        return true;
                    }
                    warn!(
                        node = %node,
                        admission = %request.admission,
                        error = %format_args!("{error:#}"),
                        "failed to commit run-bound scheduler admission decision"
                    );
                }
            }
        }
        retry_immediately
    }
}

/// Computes the canonical sorted list of authorized unit assignments for `node` from the
/// committed `unit_records` in `inputs`.
fn authorized_units_for_node(
    inputs: &AutomaticSchedulePublication<'_>,
    node: &ClusterNodeName,
) -> Vec<AuthorizedUnitAssignment> {
    let mut assigned = Vec::new();
    for (domain, units) in inputs.committed.unit_records() {
        for (unit, record) in units {
            if record.actual.is_primary_on(node) {
                let is_switched_source = record.moving.as_ref().is_some_and(|recorded| {
                    recorded.phase == MovePhase::Switched && &recorded.unit_move.source.node == node
                });
                if is_switched_source {
                    continue;
                }
                assigned.push(AuthorizedUnitAssignment {
                    domain: domain.clone(),
                    unit: unit.clone(),
                    role: AuthorizedUnitRole::Primary {
                        owner_revision: record.owner_revision,
                        unit_generation: record.generation,
                        move_id: record.moving.as_ref().map(|m| m.unit_move.id),
                        move_phase: record.moving.as_ref().map(|m| m.phase),
                    },
                });
            } else if record
                .actual
                .replica_nodes()
                .into_iter()
                .any(|replica| replica == node)
            {
                assigned.push(AuthorizedUnitAssignment {
                    domain: domain.clone(),
                    unit: unit.clone(),
                    role: AuthorizedUnitRole::Replica {
                        owner_revision: record.owner_revision,
                        unit_generation: record.generation,
                    },
                });
            }
        }
    }
    assigned.sort();
    assigned
}
