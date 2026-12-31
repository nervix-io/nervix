//! Admission of observed partition topology changes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Ordering a topology publication against admitted transaction steps in its domain.
//! - **Depends on.** The replicated schedule, committed transaction records and their notifications.
//! - **Must not know.** Brokers, topology planning or runtime ownership handoffs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns admission against committed transaction state")
)]

use nervix_models::DomainName;
use nervix_primitives::{sync::watch, task};

use crate::{
    AppliedConsensusCommand, AppliedEntryContext, ConsensusConflict, DomainChange, LeaderTenure,
    Observer, StateMachineChanges, StateMachineData,
};

pub(super) fn apply(
    state: &mut StateMachineData,
    tenure: &LeaderTenure,
    change: &DomainChange,
    context: AppliedEntryContext,
) -> AppliedConsensusCommand {
    if context.leader_term != tenure.term {
        return AppliedConsensusCommand::conflict(
            "partition observation leader tenure changed".to_string(),
        );
    }
    let domain = change.domain();
    if state.transactions.has_uncommitted_step_in(domain) {
        return AppliedConsensusCommand::conflict(
            ConsensusConflict::PartitionTopologyCommitPending {
                domain: domain.clone(),
            },
        );
    }
    if let Err(refusal) = state.apply_domain_change(change) {
        return AppliedConsensusCommand::conflict(refusal.current_context().clone());
    }
    if change.records_move_begin_only() {
        AppliedConsensusCommand::applied(StateMachineChanges {
            moves_changed: true,
            ..StateMachineChanges::default()
        })
    } else {
        AppliedConsensusCommand::applied(StateMachineChanges {
            schedule_changed: true,
            ..StateMachineChanges::default()
        })
    }
}

impl Observer {
    /// Whether the locally applied state has an admitted step that the publication would stale.
    /// The replicated decision checks again because a transaction can be admitted after this read.
    pub fn partition_topology_commit_pending(&self, domain: &DomainName) -> bool {
        self.inner
            .store
            .inner
            .state()
            .transactions
            .has_uncommitted_step_in(domain)
    }

    /// Waits until the domain has no admitted step left to commit, or consensus stops publishing.
    pub async fn wait_for_partition_topology_turn(&self, domain: &DomainName) -> bool {
        wait_for_commit_steps(self.subscribe_transactions(), || {
            self.partition_topology_commit_pending(domain)
        })
        .await
    }
}

async fn wait_for_commit_steps(
    mut progress: watch::Receiver<u64>,
    pending: impl Fn() -> bool,
) -> bool {
    loop {
        task::consume_budget().await;
        progress.mark_unchanged();
        if !pending() {
            return true;
        }
        if progress.changed().await.is_err() {
            return false;
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models an observation waiting for commit progress")
)]
mod shuttle_tests {
    use nervix_model_harness::shuttle::check_dfs;
    use nervix_primitives::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    #[test]
    fn shuttle_the_last_admitted_step_wakes_the_topology_publication() {
        check_dfs(
            || {
                nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("the modeled runtime needs no external resources")
                    .block_on(async {
                        let (progress, subscribed) = watch::channel(0);
                        let steps = Arc::new(AtomicUsize::new(2));
                        let remaining = steps.clone();
                        let waiter = task::spawn(async move {
                            assert!(
                                wait_for_commit_steps(subscribed, || {
                                    remaining.load(Ordering::SeqCst) != 0
                                })
                                .await
                            );
                        });
                        steps.store(1, Ordering::SeqCst);
                        progress.send_replace(1);
                        task::yield_now().await;
                        assert!(
                            !waiter.is_finished(),
                            "an admitted step still needs to commit"
                        );
                        steps.store(0, Ordering::SeqCst);
                        progress.send_replace(2);
                        waiter.await.expect("the last step wakes the publication");
                    });
            },
            Some(1_000),
        );
    }
}
