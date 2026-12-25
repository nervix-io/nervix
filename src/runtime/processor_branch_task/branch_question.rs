//! What a processor learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The question to the parametrizer partition's owner about the lifetime a batch belongs
//!   to, which also tells the owner that the branch is active, asked again until it is answered. Its
//!   wait while a planned move of the partition keeps the owner from answering, and how the unit's
//!   end or its stop ends the question.
//! - **Depends on.** The partition's owner, the wait for a planned move of the partition, this
//!   node's table of it, the domain's shutdown and what tells the unit to end.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.
//!
//! A branch's own task asks about each of its batches, so a branch that waits for the answer holds
//! back only its own senders. It knows the lifetime it runs in, so it only asks whether that one goes
//! on. The unit asks which lifetime a batch belongs to when the batch's branch has no task here.
//!
//! The batch stays in its place in the relay while its question waits. After a wait for a planned
//! move whoever asked accepts the batch anew, so the owner records the time the branch became active
//! with it after the move, and not the time the wait began.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{
    parametrizer_partition::{BranchOwnershipError, PartitionMove, PartitionMoveWait},
    relay_interaction::wait_for_shutdown,
};

/// What a processor unit learned about the branch of a batch.
#[derive(Debug)]
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The partition's owner ended the branch while the batch was in flight. The ended lifetime
    /// cannot take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// A planned move of the partition kept its owner from deciding, and the wait for it is over. The
    /// unit accepts the batch anew and asks again.
    AskAgain,
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

/// What a branch that runs here learned about its own lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnLifetime {
    /// It goes on with the batch.
    GoesOn,
    /// The partition's owner no longer names it.
    Ended,
    /// A planned move of the partition kept its owner from deciding, and the wait for it is over. The
    /// branch accepts the batch anew and asks again.
    AskAgain,
}

/// How the report that a branch became active with a batch ended.
enum ActivityReport {
    /// The branch goes on in the lifetime it was reported in.
    GoesOn,
    /// The partition's owner no longer holds the branch in that lifetime.
    Ended(Report<ProcessorBranchTaskError>),
    /// The wait for a planned move of the partition is over.
    AskAgain,
}

/// Whom the branches of one processor unit ask about their batches, and until when.
#[derive(Clone)]
pub(super) struct BranchQuestion {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) parametrizer: ParametrizerName,
    /// The domain's shutdown, which is what tells the unit to stop.
    pub(super) stop: watch::Receiver<bool>,
    /// Cancelled once a handover or the drop of the processor tells the unit to end.
    pub(super) told_to_end: CancellationToken,
}

impl BranchQuestion {
    /// Learns which lifetime of `key`'s branch a batch accepted at `accepted_at` belongs to, and
    /// tells the partition's owner that the branch is active.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away. A teardown
    /// removes the domain's plan before it stops the domain's units, and without the plan no owner
    /// can be asked, so a stopping unit waits for no answer: this node's own table decides, which
    /// the node keeps until its units have ended.
    pub(super) async fn learn_branch(
        &self,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> BatchBranch {
        nervix_primitives::select! {
            biased;
            branch = self.ask_owner(key, accepted_at) => branch,
            () = self.stopping() => {
                match self.runtime.named_branch_incarnation(&self.domain, &self.parametrizer, key) {
                    Ok(incarnation) => BatchBranch::Held(incarnation),
                    Err(error) => BatchBranch::UnnamedAtStop(error),
                }
            }
        }
    }

    /// Tells the partition's owner that the branch `key`, which runs here in its lifetime
    /// `incarnation`, accepted a batch at `accepted_at`, and answers whether the branch lives on in
    /// that lifetime. It waits for the answer as [`Self::learn_branch`] does.
    pub(super) async fn lives_on_with(
        &self,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> OwnLifetime {
        nervix_primitives::select! {
            biased;
            report = self.report_activity(key, incarnation, accepted_at) => match report {
                ActivityReport::GoesOn => OwnLifetime::GoesOn,
                ActivityReport::Ended(_) => OwnLifetime::Ended,
                ActivityReport::AskAgain => OwnLifetime::AskAgain,
            },
            () = self.stopping() => {
                match self.runtime.named_branch_incarnation(&self.domain, &self.parametrizer, key) {
                    Ok(named) if named == incarnation => OwnLifetime::GoesOn,
                    Ok(_) | Err(_) => OwnLifetime::Ended,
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
    /// branch, or rested for a planned move. It has no end of its own.
    async fn ask_owner(&self, key: &BranchKey, accepted_at: Timestamp) -> BatchBranch {
        let Some(incarnation) = self.follow_owner(key).await else {
            // A complete current-owner table says this branch was removed while its input was in
            // flight.
            return BatchBranch::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            }));
        };
        match self.report_activity(key, incarnation, accepted_at).await {
            ActivityReport::GoesOn => BatchBranch::Held(incarnation),
            ActivityReport::Ended(error) => BatchBranch::Ended(error),
            ActivityReport::AskAgain => BatchBranch::AskAgain,
        }
    }

    /// Reports the activity of `key`'s branch in its lifetime `incarnation` until the partition's
    /// owner has taken it, no longer holds the branch in that lifetime, or rested for a planned move
    /// that this waited for. It has no end of its own.
    ///
    /// A unit that was told to hand over, or to end with its processor, asks once more after a
    /// refusal. If the owner then rests for a move, was replaced or has left, the branch goes on with
    /// its batch all the same: this node may install the partition's next owner only once the unit
    /// has ended, or not at all. The branch's idle time then runs from the activity its owner
    /// recorded last.
    async fn report_activity(
        &self,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> ActivityReport {
        let mut watched = None;
        // Whether the unit had been told to end when it asked.
        let mut ends = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let refusal = match self
                .runtime
                .report_branch_activity(
                    &self.domain,
                    &self.parametrizer,
                    key,
                    incarnation,
                    nervix_interconnect::BranchActivitySource::ProcessorInput,
                    accepted_at,
                )
                .await
            {
                Ok(()) => return ActivityReport::GoesOn,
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
                    self.runtime.partition_move(watched.take(), refusal)
                )
                .await;
                match moving {
                    Ok(PartitionMove::Found(found)) => {
                        watched = found;
                        continue;
                    }
                    Ok(PartitionMove::Underway(partition_move)) => {
                        self.wait_out(partition_move).await;
                        return ActivityReport::AskAgain;
                    }
                    Err(error) => error,
                }
            };
            if self
                .runtime
                .refresh_branch_partition_view(&self.domain, &self.parametrizer, key)
                .await
                .is_ok()
                && let Ok(decision) = self.runtime.entrypoint_branch_incarnation(
                    &self.domain,
                    &self.parametrizer,
                    key,
                )
                && decision != Some(incarnation)
            {
                return ActivityReport::Ended(error.change_context(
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
                    "a processor unit that ends runs its input without a recorded activity"
                );
                return ActivityReport::GoesOn;
            }
            tracing::debug!(
                domain = self.domain.as_str(),
                branch = %BranchScope::from(key),
                error = %format_args!("{error:#}"),
                "processor branch activity will retry after owner handoff"
            );
            nervix_primitives::declare_timer!(
                retry,
                "Retry reporting processor branch activity after an owner or transport failure",
                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                    self.runtime.branch_follow_retry_interval(),
                )
            )
            .await;
        }
    }

    /// Waits until a batch that met a moving partition is worth asking about again: the move that
    /// kept the owner from recording it ended, or the unit was told to end or to stop. The operation
    /// that ends the unit can be what keeps the move from ending on this node.
    pub(super) async fn wait_out(&self, mut partition_move: PartitionMoveWait) {
        nervix_primitives::select! {
            biased;
            () = self.told_to_end.cancelled() => {}
            () = self.stopping() => {}
            () = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a batch waits here only when it meets a partition that is moving to another node",
                partition_move.ended()
            ) => {}
        }
    }

    /// The lifetime of `key`'s branch in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either.
    async fn follow_owner(&self, key: &BranchKey) -> Option<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) =
                self.runtime
                    .entrypoint_branch_incarnation(&self.domain, &self.parametrizer, key)
            {
                return Some(incarnation);
            }
            match self
                .runtime
                .refresh_branch_partition_view(&self.domain, &self.parametrizer, key)
                .await
            {
                Ok(()) => {
                    if let Ok(decision) = self.runtime.entrypoint_branch_incarnation(
                        &self.domain,
                        &self.parametrizer,
                        key,
                    ) {
                        return decision;
                    }
                }
                // A stopping unit does not ask again.
                Err(_) if *self.stop.borrow() => {}
                Err(error) => self.runtime.events().report_error(format!(
                    "processor branch table refresh in domain '{}' will retry: {error:#}",
                    self.domain.as_str(),
                )),
            }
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
}
