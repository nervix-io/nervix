//! What a processor learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The question to the parametrizer partition's owner about the lifetime a batch belongs
//!   to, which also tells the owner that the branch is active, asked again until it is answered, and
//!   how the unit's stop ends that question.
//! - **Depends on.** The partition's owner, this node's table of the partition and the domain's
//!   shutdown.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.
//!
//! A branch's own task asks about each of its batches, so a branch that waits for the answer holds
//! back only its own senders. It knows the lifetime it runs in, so it only asks whether that one goes
//! on. The unit asks which lifetime a batch belongs to when the batch's branch has no task here.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{
    parametrizer_partition::BranchOwnershipError, relay_interaction::wait_for_shutdown,
};

/// What a processor learned about the branch of a batch.
#[derive(Debug)]
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The partition's owner ended the branch while the batch was in flight. The ended lifetime
    /// cannot take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

/// Whom the branches of one processor unit ask about their batches, and until when.
#[derive(Clone)]
pub(super) struct BranchQuestion {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) parametrizer: ParametrizerName,
    /// The domain's shutdown, which is what tells the unit to stop.
    pub(super) stop: watch::Receiver<bool>,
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
    ) -> bool {
        nervix_primitives::select! {
            biased;
            reported = self.report_activity(key, incarnation, accepted_at) => reported.is_ok(),
            () = self.stopping() => {
                match self.runtime.named_branch_incarnation(&self.domain, &self.parametrizer, key) {
                    Ok(named) => named == incarnation,
                    Err(_) => false,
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
    async fn ask_owner(&self, key: &BranchKey, accepted_at: Timestamp) -> BatchBranch {
        let Some(incarnation) = self.follow_owner(key).await else {
            // A complete current-owner table says this branch was removed while its input was in
            // flight.
            return BatchBranch::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            }));
        };
        match self.report_activity(key, incarnation, accepted_at).await {
            Ok(()) => BatchBranch::Held(incarnation),
            Err(ended) => BatchBranch::Ended(ended),
        }
    }

    /// Reports the activity of `key`'s branch in its lifetime `incarnation` until the partition's
    /// owner has taken it, or no longer holds the branch in that lifetime. It has no end of its own.
    async fn report_activity(
        &self,
        key: &BranchKey,
        incarnation: u64,
        accepted_at: Timestamp,
    ) -> error_stack::Result<(), ProcessorBranchTaskError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let error = match self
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
                Ok(()) => return Ok(()),
                Err(error) => error,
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
                return Err(
                    error.change_context(ProcessorBranchTaskError::OwnerDecision {
                        branch: BranchScope::from(key),
                    }),
                );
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

    /// The lifetime of `key`'s branch in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either.
    async fn follow_owner(&self, key: &BranchKey) -> Option<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) = self.runtime.entrypoint_branch_incarnation(
                &self.domain,
                &self.parametrizer,
                key,
            ) {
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
