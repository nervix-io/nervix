//! Publication of one automatic scheduling decision.
//!
//! Layer: control plane.
//! - **Owns.** Preparing forced moves, revalidating their inputs and publishing or rejecting them.
//! - **Depends on.** The member runs placement counts on, committed planning inputs and the
//!   recovery coordinator.
//! - **Must not know.** Placement rules, checkpoint contents or how a destination installs them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns automatic schedule publication")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{AutomaticScheduleInput, ConsensusError};
use nervix_interconnect::ForcedOwnershipRecoveryRound;
use nervix_models::ScheduledDomain;
use tracing::{info, warn};

use super::{
    member_runs::MemberRuns,
    ownership_handoff::{
        ForcedOwnershipRecoveryCoordinator, ForcedRecoveryPreparations, ForcedRecoveryReadiness,
    },
    session_service::SessionServiceImpl,
};

pub(super) struct AutomaticSchedulePublication<'a> {
    pub(super) committed: &'a AutomaticScheduleInput,
    pub(super) member_runs: &'a MemberRuns,
}

impl SessionServiceImpl {
    pub(super) async fn publish_automatic_schedule(
        &self,
        inputs: &AutomaticSchedulePublication<'_>,
        current: Option<&ScheduledDomain>,
        mut schedule: ScheduledDomain,
        trigger: &'static str,
    ) -> bool {
        let domain = schedule.domain().clone();
        let fence = inputs.committed.fence();
        let node_incarnations = inputs.member_runs.incarnations();
        let mut preparations = None;
        let mut readiness = ForcedRecoveryReadiness::Ready;
        if let Some(current) = current {
            let coordination = self
                .inner
                .interconnect
                .next_coordination_identity()
                .assured("one running process cannot exhaust its coordination sequence");
            let round = ForcedOwnershipRecoveryRound {
                leader_term: fence.leader_tenure().term(),
                coordination,
            };
            let attempts = preparations.insert(ForcedRecoveryPreparations::new(
                self,
                fence.leader_tenure().clone(),
                round,
            ));
            readiness = ForcedOwnershipRecoveryCoordinator {
                recovery_budget: inputs
                    .committed
                    .runtime_state()
                    .parameters
                    .verified("scheduling starts after committed policy initialization")
                    .values
                    .forced_recovery_budget(),
                runtime: &self.inner.runtime,
                interconnect: &self.inner.interconnect,
                local_node_id: self.inner.consensus.local_node_id(),
                node_incarnations: &node_incarnations,
            }
            .prepare_schedule(current, &mut schedule, attempts)
            .await;
        }

        let planning = inputs.committed.planning_inputs(&domain).verified(
            "the automatic runtime snapshot and planning inputs contain the same domains",
        );
        let change = planning.placement_change(Some(&schedule));
        let unpublished_reason = if readiness == ForcedRecoveryReadiness::BudgetPassed {
            Some("a forced recovery could not safely verify the copies held by live nodes")
        } else if self.inner.consensus.current_leader_tenure().as_ref()
            != Some(fence.leader_tenure())
        {
            Some("the automatic decision's leader tenure changed")
        } else {
            // What the change read is fenced where it applies. This node's own evidence is not
            // committed, so it is read again here: a run recorded lost that answers again while its
            // work was being prepared elsewhere keeps that work.
            let evidence = self.run_evidence().await;
            let current = MemberRuns::of(inputs.committed.topology(), &evidence);
            let counted = change.reads.counted_nodes();
            let planned = inputs
                .member_runs
                .eligibility(domain.clone(), counted.clone());
            let found = current.eligibility(domain.clone(), counted);
            (found != planned).then_some("the member runs placement counts on changed")
        };
        if let Some(reason) = unpublished_reason {
            info!(
                domain = domain.as_str(),
                trigger, reason, "discarded an automatic schedule before publication"
            );
            return false;
        }

        if let Some(attempts) = preparations.as_mut() {
            attempts.begin_publication();
        }
        match self
            .inner
            .consensus
            .apply_automatic_domain_schedule(fence, change)
            .await
        {
            Ok(()) => {
                if let Some(attempts) = preparations.as_mut() {
                    attempts.confirm_publication();
                }
                true
            }
            Err(error) => {
                // A leader-change response can refer to an entry already covered by a snapshot.
                // An applied conflict proves that this proposal left the schedule unchanged.
                if matches!(error.current_context(), ConsensusError::Conflict(_))
                    && let Some(attempts) = preparations.as_mut()
                {
                    attempts.reject_publication();
                }
                warn!(domain = domain.as_str(), trigger, error = %format_args!("{error:#}"), "failed to publish an automatic schedule");
                false
            }
        }
    }
}
