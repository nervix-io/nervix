//! What a processor unit learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The unit's question to the parametrizer partition's owner about the lifetime a batch
//!   belongs to, asked again until it is answered, and how the unit's stop ends that question.
//! - **Depends on.** The partition's owner, this node's table of the partition and the domain's
//!   shutdown.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{
    parametrizer_partition::BranchOwnershipError, relay_interaction::wait_for_shutdown,
};

/// What a unit learned about the branch of a batch.
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The partition's owner ended the branch while the batch was in flight. The ended lifetime
    /// cannot take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

impl ProcessorNodeDispatchContext<'_> {
    /// Learns which lifetime of `key`'s branch a batch accepted at `accepted_at` belongs to, and
    /// tells the partition's owner that the branch is active.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away. A teardown
    /// removes the domain's plan before it stops the domain's units, and without the plan no owner
    /// can be asked, so a stopping unit waits for no answer: this node's own table decides, which
    /// the node keeps until its units have ended.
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

    /// Asks until the partition's owner has taken the activity of the batch, or has ended the
    /// batch's branch. It has no end of its own.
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
        loop {
            nervix_primitives::task::consume_budget().await;
            let error = match self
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
                Err(error) => error,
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
                    self.runtime_handle.branch_follow_retry_interval(),
                )
            )
            .await;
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
