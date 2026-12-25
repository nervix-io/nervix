//! What a processor unit learns about the branch of a batch before it takes the batch in.
//!
//! Layer: data plane.
//!
//! - **Owns.** The unit's question to the parametrizer partition's owner about the lifetime a batch
//!   belongs to, asked again until it is answered or a planned move of the partition keeps the
//!   owner from answering, whether the batch's activity report then travels on a task of its own,
//!   and how the unit's end or its stop ends that question.
//! - **Depends on.** The partition's owner, the wait for a planned move of the partition, this
//!   node's table of it, the domain's shutdown and what tells the unit to end.
//! - **Must not know.** Branch task lifecycles, processor state, acknowledgements, Plexus text or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::parametrizer_partition::{BranchOwnershipError, LiveBranch};

/// What a unit learned about the branch of a batch.
pub(super) enum BatchBranch {
    /// The branch lives, in this lifetime.
    Held(u64),
    /// The branch lives in this lifetime and already runs here, and the partition's owner runs on
    /// another node. The batch's activity report travels to that owner on a task of its own, and
    /// the branch runs the batch once the owner recorded it.
    Owed {
        incarnation: u64,
        report: OwedActivityReport,
    },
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
    /// finds the partition moving. When the branch already runs here in the lifetime the unit
    /// follows, `held`, and the owner runs on another node, the unit waits for no answer: the
    /// report travels on a task of its own ([`BatchBranch::Owed`]), which waits out a move itself.
    /// A teardown removes the domain's plan before it stops the domain's units, and without the
    /// plan no owner can be asked, so a stopping unit waits for no answer: this node's own table
    /// decides, which the node keeps until its units have ended.
    pub(super) async fn learn_branch(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        held: Option<u64>,
    ) -> BatchBranch {
        nervix_primitives::select! {
            biased;
            branch = self.ask_owner(parametrizer, key, accepted_at, held) => branch,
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

    /// Asks until the partition's owner has taken the activity of the batch, has ended the batch's
    /// branch, or rests for a planned move, or until the unit's end settles the question
    /// ([`ActivityQuestion::ask`]). It has no end of its own. A branch that already runs here in
    /// the lifetime `held`, under an owner on another node, has its report sent on a task of its
    /// own instead.
    async fn ask_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        accepted_at: Timestamp,
        held: Option<u64>,
    ) -> BatchBranch {
        let Some(followed) = self.follow_owner(parametrizer, key).await else {
            // A complete current-owner table says this branch was removed while its input was in
            // flight.
            return BatchBranch::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            }));
        };
        let activity = ProcessorInputActivity {
            domain: self.domain,
            parametrizer,
            key,
            scope: BranchScope::from(key),
            incarnation: followed.incarnation,
            accepted_at,
        };
        let ending = UnitEndSignals::new(self.told_to_end, self.stop);
        if followed.owner_elsewhere && held == Some(followed.incarnation) {
            return BatchBranch::Owed {
                incarnation: followed.incarnation,
                report: OwedActivityReport::send(self.runtime_handle, &activity, ending),
            };
        }
        let mut question = ActivityQuestion::new(activity, ending);
        loop {
            nervix_primitives::task::consume_budget().await;
            match question.ask(self.runtime_handle).await {
                ActivityStep::Settled(
                    BranchActivityRecord::Recorded | BranchActivityRecord::Unrecorded,
                ) => return BatchBranch::Held(followed.incarnation),
                ActivityStep::Settled(BranchActivityRecord::Refused(failure)) => {
                    return BatchBranch::Ended(failure);
                }
                ActivityStep::Resting(partition_move) => {
                    return BatchBranch::Resting(partition_move);
                }
                ActivityStep::Again => {}
                ActivityStep::Later => wait_to_ask_again(self.runtime_handle).await,
            }
        }
    }

    /// The live branch of `key` in the current owner's table, read from that owner when this
    /// node's copy does not name the branch, or nothing when the owner does not hold it either.
    async fn follow_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> Option<LiveBranch> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(followed)) =
                self.runtime_handle
                    .live_branch(self.domain, parametrizer, key)
            {
                return Some(followed);
            }
            match self
                .runtime_handle
                .refresh_branch_partition_view(self.domain, parametrizer, key)
                .await
            {
                Ok(()) => {
                    if let Ok(decision) =
                        self.runtime_handle
                            .live_branch(self.domain, parametrizer, key)
                    {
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
