//! The waits before a backup takes its cut.
//!
//! Layer: control plane.
//! - **Owns.** How the cut waits for the domain's mutation lease and alteration guard, under one
//!   deadline and the coordinator's elected tenure, and when that tenure ended.
//! - **Depends on.** Committed lease and leader observations and the runtime's alteration guard.
//! - **Must not know.** How the cut drains work or captures and transfers state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the backup cut's waits")
)]

use std::future::Future;

use error_stack::{Report, ResultExt as _};
use nervix_consensus::{
    CommandExecution, ConsensusConflict, ConsensusError, DomainMutationError, LeaderTenure,
    LeadershipObservation, Proposer,
};
use nervix_models::{CommandExecutionReference, DomainName, UserName};
use nervix_primitives::time::{Instant, timeout_at};

use super::{BackupError, CutProgress};
use crate::runtime::{DomainAlterGuard, Runtime};

/// Completes once `tenure` no longer leads the cluster, or this node stopped observing who does.
pub(super) async fn tenure_ended(consensus: &Proposer, tenure: &LeaderTenure) {
    let mut topology = consensus.subscribe_topology();
    loop {
        nervix_primitives::task::consume_budget().await;
        if topology.leader_tenure().as_ref() != Some(tenure) || !topology.changed().await {
            return;
        }
    }
}

pub(super) struct CutWait<'a> {
    pub(super) consensus: &'a Proposer,
    pub(super) tenure: &'a LeaderTenure,
    pub(super) domain: &'a DomainName,
    pub(super) progress: &'a CutProgress,
    pub(super) deadline: Instant,
}

impl CutWait<'_> {
    pub(super) async fn acquire_lease(
        &self,
        reference: &CommandExecutionReference,
        owner: &UserName,
        digest: [u8; 32],
    ) -> Result<CommandExecution, Report<BackupError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let available = self
                .wait(
                    self.consensus
                        .wait_for_command_domain_mutation_turn(self.domain, reference),
                )
                .await?;
            if !available {
                return Err(Report::new(self.coordinator_changed()));
            }
            self.progress.ensure_within(self.deadline)?;
            let attempted_under = self.consensus.current_writable_tenure();
            // A submitted acquisition can commit after its caller's deadline. Observe its outcome
            // so the caller can release any lease the command actually took.
            let refused = match self
                .consensus
                .try_acquire_command_domain_mutation(
                    reference.clone(),
                    owner.clone(),
                    digest,
                    self.domain.clone(),
                )
                .await
            {
                Ok(acquired) => return Ok(acquired),
                Err(refused) => refused,
            };
            if Instant::now() >= self.deadline {
                return Err(refused.change_context(self.progress.timeout()));
            }
            let ready = match refused.current_context() {
                ConsensusError::Conflict(ConsensusConflict::DomainMutation { cause })
                    if matches!(
                        cause.as_ref(),
                        DomainMutationError::Conflict { .. } | DomainMutationError::Stopping { .. }
                    ) =>
                {
                    // Another command won the race. Read its committed ownership before proposing
                    // again, even if this refused request advanced the applied log index.
                    continue;
                }
                ConsensusError::LeadershipLost {
                    observed: LeadershipObservation::UnconfirmedLease { term },
                } => self
                    .wait(
                        self.consensus
                            .wait_for_write_after_refusal(*term, attempted_under.as_ref()),
                    )
                    .await
                    .map(|outcome| outcome.map(|_| ())),
                ConsensusError::LogRetentionSaturated { .. } => {
                    self.wait(self.consensus.wait_for_log_room()).await.map(Ok)
                }
                _ => return Err(refused.change_context(self.lease_failure())),
            };
            ready
                .map_err(|end| end.attach(refused))?
                .change_context_lazy(|| self.lease_failure())?;
        }
    }

    pub(super) async fn acquire_alteration_guard(
        &self,
        runtime: &Runtime,
    ) -> Result<DomainAlterGuard, Report<BackupError>> {
        self.wait(async {
            loop {
                nervix_primitives::task::consume_budget().await;
                runtime.wait_for_domain_alter_release(self.domain).await;
                if let Some(guard) = runtime.try_begin_domain_alter(self.domain) {
                    return guard;
                }
            }
        })
        .await
    }

    async fn wait<T>(&self, input: impl Future<Output = T>) -> Result<T, Report<BackupError>> {
        self.progress.ensure_within(self.deadline)?;
        nervix_primitives::declare_timer!(
            deadline,
            "The mutation lease and alteration guard spend the backup cut's own budget",
            timeout_at(self.deadline, async {
                nervix_primitives::select! {
                    biased;
                    () = tenure_ended(self.consensus, self.tenure) => {
                        Err(Report::new(self.coordinator_changed()))
                    }
                    event = input => Ok(event),
                }
            })
        )
        .await
        .map_err(|_| Report::new(self.progress.timeout()))?
    }

    fn coordinator_changed(&self) -> BackupError {
        BackupError::CoordinatorChanged {
            domain: self.domain.clone(),
        }
    }

    fn lease_failure(&self) -> BackupError {
        BackupError::CaptureDomain {
            domain: self.domain.clone(),
            reason: "could not acquire the domain's mutation lease".to_string(),
        }
    }
}
