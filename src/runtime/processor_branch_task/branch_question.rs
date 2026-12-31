//! What a processor learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which lifetime a batch belongs to: the one that counts it, if the parametrizer
//!   partitions' tables on this node let the unit take the batch. Otherwise the question to the
//!   partition's owner, asked again until it is answered, and how the unit's stop ends that
//!   question.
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
    partition_claims::UnitPartitionTransition, relay_interaction::wait_for_shutdown,
};

/// What a processor unit learned about the branch of a batch.
#[derive(Debug)]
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

/// What a branch that runs here learned about its own lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnLifetime {
    /// It goes on with the batch.
    GoesOn,
    /// The partition's owner no longer names it.
    Ended,
}

/// Whom the branches of one processor unit ask about their batches, and until when.
#[derive(Clone)]
pub(super) struct BranchQuestion {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) parametrizer: ParametrizerName,
    /// The domain's shutdown, which is what tells the unit to stop.
    pub(super) stop: watch::Receiver<bool>,
    /// The partition transition the unit is in, if keys must be looked up while it lasts.
    pub(super) partition_transition: Option<UnitPartitionTransition>,
}

impl BranchQuestion {
    /// Learns which lifetime of `key`'s branch a batch carrying `work` belongs to.
    ///
    /// The batch is counted in its branch on this node, so `work` names the lifetime and says
    /// whether it lasts once a table of the partition has named it here. The table is read for a
    /// batch that no branch counts, and while a key's partition has to be looked up.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away. A teardown
    /// removes the domain's plan before it stops the domain's units, and without the plan no owner
    /// can be asked, so a stopping unit waits for no answer: this node's own table decides, which
    /// the node keeps until its units have ended.
    pub(super) async fn learn_branch(
        &self,
        key: &BranchKey,
        work: Option<&BranchWork>,
    ) -> BatchBranch {
        if let Some(branch) = work {
            if self.takes(key, branch) {
                return BatchBranch::Held(branch.incarnation());
            }
            if branch.is_removed() && self.key_lookup().is_none() {
                return BatchBranch::decided(key, None);
            }
            return nervix_primitives::select! {
                biased;
                incarnation = self.follow_count(key, branch) => {
                    BatchBranch::decided(key, incarnation)
                }
                () = self.stopping() => {
                    match self.runtime.named_branch_incarnation(&self.domain, &self.parametrizer, key) {
                        Ok(incarnation) => BatchBranch::Held(incarnation),
                        Err(error) => BatchBranch::UnnamedAtStop(error),
                    }
                }
            };
        }
        nervix_primitives::select! {
            biased;
            incarnation = self.follow_owner(key) => {
                BatchBranch::decided(key, incarnation)
            }
            () = self.stopping() => {
                match self.runtime.named_branch_incarnation(&self.domain, &self.parametrizer, key) {
                    Ok(incarnation) => BatchBranch::Held(incarnation),
                    Err(error) => BatchBranch::UnnamedAtStop(error),
                }
            }
        }
    }

    /// Answers whether the branch `key`, running here in `incarnation`, still owns a batch
    /// carrying `work`.
    pub(super) async fn lives_on_with(
        &self,
        key: &BranchKey,
        incarnation: u64,
        work: Option<&BranchWork>,
    ) -> OwnLifetime {
        if let Some(branch) = work
            && self.takes(key, branch)
        {
            return if branch.incarnation() == incarnation {
                OwnLifetime::GoesOn
            } else {
                OwnLifetime::Ended
            };
        }
        match self.learn_branch(key, work).await {
            BatchBranch::Held(held) if held == incarnation => OwnLifetime::GoesOn,
            BatchBranch::Held(_) | BatchBranch::Ended(_) | BatchBranch::UnnamedAtStop(_) => {
                OwnLifetime::Ended
            }
        }
    }

    /// Whether the unit takes a batch that `branch` counts, by the tables on this node.
    ///
    /// It does as soon as one of them names the branch. A unit that gave its part of the branch to
    /// the claimant of the key refuses what comes for that part later.
    ///
    /// While keys have to be looked up, though, the lookup starts such a part again when it finds
    /// the key here. The claimant then has the unit forget the key, and what the part took
    /// meanwhile goes with it. So the unit's own partition, or the one that entry points route the
    /// key to, still has to have this very branch. A partition that gave the branch away has it no
    /// longer.
    fn takes(&self, key: &BranchKey, branch: &BranchWork) -> bool {
        let Some(transition) = self.key_lookup() else {
            return branch.is_held();
        };
        let incarnation = branch.incarnation();
        if let Ok(Some(kept)) =
            self.runtime
                .transition_branch_incarnation(&self.domain, transition, key)
            && kept == incarnation
        {
            return true;
        }
        match self
            .runtime
            .named_branch_incarnation(&self.domain, &self.parametrizer, key)
        {
            Ok(kept) => kept == incarnation,
            Err(_) => false,
        }
    }

    /// The change of the partition count this unit is in, if a key does not tell the unit that
    /// holds it while that change lasts.
    fn key_lookup(&self) -> Option<&UnitPartitionTransition> {
        let transition = self.partition_transition.as_ref()?;
        transition.needs_key_lookup().then_some(transition)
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
    ///
    /// While keys have to be looked up, a table can name a branch that its partition gave away, so
    /// only the owner's answer settles whether the branch is over for this unit.
    async fn follow_count(&self, key: &BranchKey, branch: &BranchWork) -> Option<u64> {
        if self.key_lookup().is_some() {
            self.hear_owner(key).await;
        } else {
            nervix_primitives::select! {
                biased;
                () = branch.named() => {},
                () = self.hear_owner(key) => {},
            }
        }
        if self.takes(key, branch) {
            return Some(branch.incarnation());
        }
        if let Some(transition) = self.partition_transition.as_ref()
            && key
                .inherited_origin()
                .is_some_and(|origin| origin.epoch < transition.epoch)
            && let Some(in_use) = self
                .runtime
                .moved_branch_for_former_origin(&self.domain, transition, key)
                .await
            && in_use.incarnation == branch.incarnation()
        {
            return Some(branch.incarnation());
        }
        None
    }

    /// Read the current owner's table of `key`'s partition until it answers.
    async fn hear_owner(&self, key: &BranchKey) {
        while !self.ask_owner(key).await {
            nervix_primitives::task::consume_budget().await;
            self.before_asking_again().await;
        }
    }

    /// The lifetime of `key`'s branch in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either. A
    /// partition that gave the branch to the one that claims its key does not hold it any longer.
    ///
    /// During a partition transition, a result that left a former partition right before its key
    /// moved to another partition still carries the former epoch's origin. If the former partition
    /// no longer names the key, fall back to the partition that now holds the moved pre-transition
    /// incarnation so the in-flight result is not lost.
    async fn follow_owner(&self, key: &BranchKey) -> Option<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) =
                self.runtime
                    .kept_branch_incarnation(&self.domain, &self.parametrizer, key)
            {
                return Some(incarnation);
            }
            if self.ask_owner(key).await
                && let Ok(decision) =
                    self.runtime
                        .kept_branch_incarnation(&self.domain, &self.parametrizer, key)
            {
                if decision.is_some() {
                    return decision;
                }
                if let Some(transition) = self.partition_transition.as_ref()
                    && key
                        .inherited_origin()
                        .is_some_and(|origin| origin.epoch < transition.epoch)
                    && let Some(in_use) = self
                        .runtime
                        .moved_branch_for_former_origin(&self.domain, transition, key)
                        .await
                {
                    return Some(in_use.incarnation);
                }
                return None;
            }
            self.before_asking_again().await;
        }
    }

    /// Reads the current owner's table of `key`'s partition into this node's view. Returns whether
    /// the owner answered.
    async fn ask_owner(&self, key: &BranchKey) -> bool {
        match self
            .runtime
            .refresh_branch_partition_view(&self.domain, &self.parametrizer, key)
            .await
        {
            Ok(()) => true,
            // A stopping unit does not report a failure caused by teardown.
            Err(_) if *self.stop.borrow() => false,
            Err(error) => {
                self.runtime.events().report_error(format!(
                    "processor branch table refresh in domain '{}' will retry: {error:#}",
                    self.domain.as_str(),
                ));
                false
            }
        }
    }

    async fn before_asking_again(&self) {
        nervix_primitives::declare_timer!(
            retry,
            "Retry the branch table refresh after an owner or transport failure",
            setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                self.runtime.branch_follow_retry_interval()
            )
        )
        .await;
    }
}

#[cfg(test)]
mod tests;
