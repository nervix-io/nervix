//! What a processor unit learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The unit's question to the parametrizer partition's owner about the lifetime a batch
//!   belongs to, asked again until it is answered or a planned move of the partition keeps the
//!   owner from answering, and how the unit's end or its stop ends that question.
//! - **Depends on.** The partition's owner, the wait for a planned move of the partition, this
//!   node's table of it, the domain's shutdown and what tells the unit to end.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::parametrizer_partition::{BranchOwnershipError, PartitionMove};

/// What a unit learned about the branch of a batch.
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The partition's owner ended the branch while the batch was in flight. The ended lifetime
    /// cannot take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// A planned move takes the partition to another node, and its owner records nothing until the
    /// move ends. The batch waits for that beside the unit's reads, its steps and its maintenance.
    Resting(PartitionMoveWait),
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

impl ProcessorNodeDispatchContext<'_> {
    /// Learns which lifetime of `key`'s branch a batch accepted at `accepted_at` belongs to, and
    /// tells the partition's owner that the branch is active.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away, or until it
    /// finds the partition moving. A teardown removes the domain's plan before it stops the
    /// domain's units, and without the plan no owner can be asked, so a stopping unit waits for no
    /// answer: this node's own table decides, which the node keeps until its units have ended.
    pub(super) async fn learn_branch(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> BatchBranch {
        nervix_primitives::select! {
            biased;
            branch = self.ask_owner(parametrizer, key, accepted_at) => branch,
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

    /// Whether the unit was told to stop. A domain that is gone tells it as well.
    fn is_stopping(&self) -> bool {
        *self.stop.borrow() || self.stop.has_changed().is_err()
    }

    /// Asks until the partition's owner has taken the activity of the batch, has ended the batch's
    /// branch, or rests for a planned move. It has no end of its own.
    ///
    /// A unit that was told to hand over, or to end with its processor, asks once more after a
    /// refusal. If the owner then rests for a move, was replaced or has left, the batch goes to
    /// its branch all the same: this node may install the partition's next owner only once the
    /// unit has ended, or not at all. The branch's idle time then runs from the activity its owner
    /// recorded last.
    async fn ask_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> BatchBranch {
        let Some(incarnation) = self.follow_owner(parametrizer, key).await else {
            // A complete current-owner table says this branch was removed while its input was in
            // flight.
            return BatchBranch::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            }));
        };
        let mut watched = None;
        // Whether the unit had been told to end when it asked.
        let mut ends = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let refusal = match self
                .runtime_handle
                .report_branch_activity(
                    self.domain,
                    parametrizer,
                    key,
                    incarnation,
                    nervix_interconnect::BranchActivitySource::ProcessorInput,
                    accepted_at,
                )
                .await
            {
                Ok(()) => return BatchBranch::Held(incarnation),
                Err(refusal) => refusal,
            };
            if !ends && self.told_to_end.is_cancelled() {
                ends = true;
                continue;
            }
            // A unit that ends or stops waits for no move.
            let error = if ends || self.is_stopping() {
                refusal
            } else {
                let moving = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a batch asks about a move only when it meets a partition that is moving",
                    self.runtime_handle.partition_move(watched.take(), refusal)
                )
                .await;
                match moving {
                    Ok(PartitionMove::Found(found)) => {
                        watched = found;
                        continue;
                    }
                    Ok(PartitionMove::Underway(partition_move)) => {
                        return BatchBranch::Resting(partition_move);
                    }
                    Err(error) => error,
                }
            };
            if self
                .runtime_handle
                .refresh_branch_partition_view(self.domain, parametrizer, key)
                .await
                .is_ok()
                && let Ok(decision) = self.runtime_handle.entrypoint_branch_incarnation(
                    self.domain,
                    parametrizer,
                    key,
                )
                && decision != Some(incarnation)
            {
                return BatchBranch::Ended(error.change_context(
                    ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(key),
                    },
                ));
            }
            if ends && !BranchOwnershipError::same_owner_may_answer(&error) {
                tracing::debug!(
                    domain = self.domain.as_str(),
                    branch = %BranchScope::from(key),
                    error = %format_args!("{error:#}"),
                    "a processor unit that ends delivers its input without a recorded activity"
                );
                return BatchBranch::Held(incarnation);
            }
            tracing::debug!(
                domain = self.domain.as_str(),
                branch = %BranchScope::from(key),
                error = %format_args!("{error:#}"),
                "processor branch activity will retry after owner handoff"
            );
            nervix_primitives::select! {
                biased;
                () = self.told_to_end.cancelled(), if !ends => {}
                () = nervix_primitives::declare_timer!(
                    retry,
                    "Retry reporting processor branch activity after an owner or transport failure",
                    setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                        self.runtime_handle.branch_follow_retry_interval(),
                    )
                ) => {}
            }
        }
    }

    /// The lifetime of `key`'s branch in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either.
    async fn follow_owner(&self, parametrizer: &ParametrizerName, key: &BranchKey) -> Option<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) =
                self.runtime_handle
                    .entrypoint_branch_incarnation(self.domain, parametrizer, key)
            {
                return Some(incarnation);
            }
            match self
                .runtime_handle
                .refresh_branch_partition_view(self.domain, parametrizer, key)
                .await
            {
                Ok(()) => {
                    if let Ok(decision) = self.runtime_handle.entrypoint_branch_incarnation(
                        self.domain,
                        parametrizer,
                        key,
                    ) {
                        return decision;
                    }
                }
                // A stopping unit does not ask again.
                Err(_) if *self.stop.borrow() => {}
                Err(error) => self.runtime_handle.events().report_error(format!(
                    "processor branch table refresh in domain '{}' will retry: {error:#}",
                    self.domain.as_str(),
                )),
            }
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
}
