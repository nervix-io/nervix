//! What a processor unit learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which lifetime a batch belongs to: the one that counts it, if the parametrizer
//!   partition's table names that one on this node. Otherwise the unit's question to the partition's
//!   owner, asked again until it is answered, and how the unit's stop ends that question.
//! - **Depends on.** The batch's count, the partition's owner, this node's table of the partition
//!   and the domain's shutdown.
//! - **Must not know.** Branch task lifecycles, processor state, the answers of acknowledgements,
//!   Plexus text or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{
    branch_work::BranchWork, parametrizer_partition::BranchOwnershipError,
    relay_interaction::wait_for_shutdown,
};

/// What a unit learned about the branch of a batch.
pub(super) enum BatchBranch {
    /// The branch exists, in this lifetime, draining or not.
    Held(u64),
    /// The partition removed the branch while the batch was in flight. The ended lifetime cannot
    /// take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

impl BatchBranch {
    /// What the partition's decision about `key` says: the lifetime it holds, or none.
    fn decided(key: &BranchKey, incarnation: Option<u64>) -> Self {
        match incarnation {
            Some(incarnation) => Self::Held(incarnation),
            None => Self::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            })),
        }
    }
}

impl ProcessorNodeDispatchContext<'_> {
    /// Learns which lifetime of `key`'s branch `batch` belongs to.
    ///
    /// The batch is counted in its branch on this node, so the count names the lifetime, and says
    /// whether it lasts once a table of the partition has named it here. The table is read for a
    /// batch that no branch counts.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away. A teardown
    /// removes the domain's plan before it stops the domain's units, and without the plan no owner
    /// can be asked, so a stopping unit waits for no answer: this node's own table decides, which
    /// the node keeps until its units have ended.
    pub(super) async fn learn_branch(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        batch: &RelayRecordBatch,
    ) -> BatchBranch {
        if let Some(hold) = batch.acks.work() {
            let branch = hold.branch();
            if branch.is_held() {
                return BatchBranch::Held(branch.incarnation());
            }
            return nervix_primitives::select! {
                biased;
                incarnation = self.follow_count(parametrizer, key, branch) => {
                    BatchBranch::decided(key, incarnation)
                },
                () = self.stopping() => {
                    BatchBranch::UnnamedAtStop(Report::new(BranchOwnershipError::Unnamed))
                }
            };
        }
        nervix_primitives::select! {
            biased;
            incarnation = self.follow_owner(parametrizer, key) => {
                BatchBranch::decided(key, incarnation)
            },
            () = self.stopping() => {
                match self.runtime_handle.named_branch_incarnation(
                    self.domain,
                    parametrizer,
                    key,
                ) {
                    Ok(incarnation) => BatchBranch::Held(incarnation),
                    Err(error) => BatchBranch::UnnamedAtStop(error),
                }
            }
        }
    }

    /// Waits until the unit is told to stop.
    async fn stopping(&self) {
        let mut stop = self.stop.clone();
        wait_for_shutdown(&mut stop).await;
    }

    /// The lifetime of `branch`, which counts a batch, once a table of its partition has named it
    /// here, or nothing when it is over.
    ///
    /// The batch came first when no table has named the branch yet. Its owner created the branch
    /// before anything of it was sent, so the owner's table, read now, names the branch or the
    /// branch is over. Another lifetime of `key` that this node's table names says nothing about
    /// this one.
    async fn follow_count(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        branch: &BranchWork,
    ) -> Option<u64> {
        nervix_primitives::select! {
            biased;
            () = branch.named() => {},
            () = self.hear_owner(parametrizer, key) => {},
        }
        branch.is_held().then(|| branch.incarnation())
    }

    /// Asks the current owner of `key`'s partition for its table until the owner has answered.
    async fn hear_owner(&self, parametrizer: &ParametrizerName, key: &BranchKey) {
        while !self.ask_owner(parametrizer, key).await {
            nervix_primitives::task::consume_budget().await;
            self.before_asking_again().await;
        }
    }

    /// The lifetime of `key`'s branch in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either. A
    /// partition that gave the branch to the one that claims its key does not hold it any longer.
    async fn follow_owner(&self, parametrizer: &ParametrizerName, key: &BranchKey) -> Option<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) =
                self.runtime_handle
                    .kept_branch_incarnation(self.domain, parametrizer, key)
            {
                return Some(incarnation);
            }
            if self.ask_owner(parametrizer, key).await
                && let Ok(decision) =
                    self.runtime_handle
                        .kept_branch_incarnation(self.domain, parametrizer, key)
            {
                return decision;
            }
            self.before_asking_again().await;
        }
    }

    /// Reads the current owner's table of `key`'s partition into this node's view. Returns whether
    /// the owner answered.
    async fn ask_owner(&self, parametrizer: &ParametrizerName, key: &BranchKey) -> bool {
        let refreshed = self
            .runtime_handle
            .refresh_branch_partition_view(self.domain, parametrizer, key)
            .await;
        match refreshed {
            Ok(()) => return true,
            // A stopping unit does not ask again.
            Err(_) if *self.stop.borrow() => {}
            Err(error) => self.runtime_handle.events().report_error(format!(
                "processor branch table refresh in domain '{}' will retry: {error:#}",
                self.domain.as_str(),
            )),
        }
        false
    }

    async fn before_asking_again(&self) {
        nervix_primitives::declare_timer!(
            retry,
            "Retry the branch table refresh after an owner or transport failure",
            setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                self.runtime_handle.branch_follow_retry_interval()
            )
        )
        .await;
    }
}
