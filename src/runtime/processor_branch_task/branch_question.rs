//! What a processor unit learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The unit's question to the parametrizer partition's owner about the lifetime a batch
//!   belongs to, asked again until it is answered, and what ends the question without that answer:
//!   the unit's stop, or a change that takes the partition from its owner.
//! - **Depends on.** The partition's owner, what this node says about a branch between two owners,
//!   its table of the partition, the domain's shutdown and the unit's handle.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::BranchActivitySource;

use super::*;
use crate::runtime::{
    parametrizer_partition::{BranchBetweenOwners, BranchOwnershipError},
    relay_interaction::wait_for_shutdown,
};

/// Whether a unit goes on running here, as its handle last told it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum UnitTenure {
    Stays,
    /// The unit hands over and ends. The change that asks it to waits for that, so whatever comes
    /// only with that change comes too late for the unit.
    Leaves,
}

/// What a unit learned about the branch of a batch.
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The partition's owner ended the branch while the batch was in flight. The ended lifetime
    /// cannot take the batch.
    Ended(Report<ProcessorBranchTaskError>),
    /// The unit is handing over, the partition's present owner does not answer, and no list of the
    /// partition is left that this node could read before the unit has ended.
    UnknownAtHandover(Report<ProcessorBranchTaskError>),
    /// The unit is stopping, and this node's table of the partition does not name the branch.
    UnnamedAtStop(Report<BranchOwnershipError>),
}

/// The lifetime a unit found for a batch before it reports the batch's activity.
enum FoundLifetime {
    Named(u64),
    /// Nobody is left to report to, or no lifetime takes the batch.
    Settled(BatchBranch),
}

/// What follows when the partition's present owner did not answer.
enum UnansweredQuestion {
    Settled(BatchBranch),
    AskAgain(Report<BranchOwnershipError>),
}

impl ProcessorNodeDispatchContext<'_> {
    /// Learns which lifetime of `key`'s branch a batch accepted at `accepted_at` belongs to, and
    /// tells the partition's owner that the branch is active.
    ///
    /// While the unit runs it asks until it knows, however long the owner is away. Two things end
    /// the question without the owner:
    ///
    /// - A change here takes the partition from an owner that does not answer. The change can wait
    ///   for this very batch, so the unit goes by what the node still knows of the partition, as
    ///   [`Runtime::branch_between_owners`] puts it together. Only a unit that stays asks again
    ///   when the node knows nothing.
    /// - A teardown removes the domain's plan before it stops the domain's units, and without the
    ///   plan no owner can be asked. A stopping unit therefore waits for no answer: this node's own
    ///   table decides, which the node keeps until its units have ended.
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
    /// batch's branch, or a change takes the partition from it. It has no end of its own.
    async fn ask_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> BatchBranch {
        let incarnation = match self.follow_owner(parametrizer, key, accepted_at).await {
            FoundLifetime::Named(incarnation) => incarnation,
            FoundLifetime::Settled(branch) => return branch,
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
                    BranchActivitySource::ProcessorInput,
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
                return BatchBranch::Ended(error.change_context(Self::undecided(key)));
            }
            let error = match self
                .settle_between_owners(parametrizer, key, accepted_at, Some(incarnation), error)
                .await
            {
                UnansweredQuestion::Settled(branch) => return branch,
                UnansweredQuestion::AskAgain(error) => error,
            };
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
    /// node's copy does not name the branch.
    async fn follow_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
    ) -> FoundLifetime {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(incarnation)) =
                self.runtime_handle
                    .entrypoint_branch_incarnation(self.domain, parametrizer, key)
            {
                return FoundLifetime::Named(incarnation);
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
                        return match decision {
                            Some(incarnation) => FoundLifetime::Named(incarnation),
                            // A complete current-owner table says this branch was removed while
                            // its input was in flight.
                            None => FoundLifetime::Settled(BatchBranch::Ended(Report::new(
                                Self::undecided(key),
                            ))),
                        };
                    }
                }
                // A stopping unit does not ask again.
                Err(_) if *self.stop.borrow() => {}
                Err(error) => {
                    match self
                        .settle_between_owners(parametrizer, key, accepted_at, None, error)
                        .await
                    {
                        UnansweredQuestion::Settled(branch) => {
                            return FoundLifetime::Settled(branch);
                        }
                        UnansweredQuestion::AskAgain(error) => {
                            self.runtime_handle.events().report_error(format!(
                                "processor branch table refresh in domain '{}' will retry: \
                                 {error:#}",
                                self.domain.as_str(),
                            ));
                        }
                    }
                }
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

    /// Settles the question after the partition's present owner failed to answer it with `error`,
    /// if a change here takes the partition from that owner. `learned` is the lifetime the batch is
    /// already known to belong to: it never moves on into another one.
    async fn settle_between_owners(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        learned: Option<u64>,
        error: Report<BranchOwnershipError>,
    ) -> UnansweredQuestion {
        let Some(decided) = self
            .runtime_handle
            .branch_between_owners(self.domain, parametrizer, key)
            .await
        else {
            return UnansweredQuestion::AskAgain(error);
        };
        match decided {
            BranchBetweenOwners::Held(incarnation)
                if learned.is_none_or(|learned| learned == incarnation) =>
            {
                self.runtime_handle
                    .tell_next_partition_owner(
                        self.domain,
                        parametrizer,
                        key,
                        incarnation,
                        BranchActivitySource::ProcessorInput,
                        accepted_at,
                    )
                    .await;
                UnansweredQuestion::Settled(BatchBranch::Held(incarnation))
            }
            BranchBetweenOwners::Held(_) | BranchBetweenOwners::Ended => {
                UnansweredQuestion::Settled(BatchBranch::Ended(
                    error.change_context(Self::undecided(key)),
                ))
            }
            BranchBetweenOwners::Unknown => match *self.tenure.borrow() {
                UnitTenure::Leaves => UnansweredQuestion::Settled(BatchBranch::UnknownAtHandover(
                    error.change_context(Self::undecided(key)),
                )),
                UnitTenure::Stays => UnansweredQuestion::AskAgain(error),
            },
        }
    }

    /// Why a batch of `key`'s branch has no lifetime to go into.
    fn undecided(key: &BranchKey) -> ProcessorBranchTaskError {
        ProcessorBranchTaskError::OwnerDecision {
            branch: BranchScope::from(key),
        }
    }
}
