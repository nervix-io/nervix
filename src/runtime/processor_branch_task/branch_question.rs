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
use crate::runtime::parametrizer_partition::{BranchOwnershipError, LiveBranch, PartitionMove};

/// The activity report a batch owes its branch's parametrizer partition owner before the branch
/// runs it, sent as the unit handed the batch over and running on a task of its own, so neither
/// the unit nor the branch's other batches wait for the owner while it travels. Dropping it ends
/// the report wherever it waits.
pub(in crate::runtime) struct OwedActivityReport(
    pub(super) AbortOnDropHandle<BranchActivityRecord>,
);

/// What a branch's parametrizer partition owner made of an activity report.
pub(super) enum BranchActivityRecord {
    /// The owner recorded the input against the branch's incarnation, so the batch runs in it.
    Recorded,
    /// The unit was told to end, and the owner then rested for a planned move, was replaced or had
    /// left. This node may install the partition's next owner only once the unit has ended, or not
    /// at all, so the batch runs in the branch all the same, and the branch's idle time runs from
    /// the activity its owner recorded last.
    Unrecorded,
    /// The owner removed or replaced the branch, so the batch is refused with this failure, and
    /// its source sends it again.
    Refused(Report<ProcessorBranchTaskError>),
}

/// What tells a unit, and every question it asks about the branches of its batches, to end or to
/// stop.
#[derive(Clone)]
struct UnitEndSignals {
    /// What the unit knows of its own end, which a handover or the drop of the processor tells it.
    tenure: watch::Receiver<UnitTenure>,
    /// The domain's shutdown, which is what tells the unit to stop.
    stop: watch::Receiver<bool>,
}

impl UnitEndSignals {
    fn new(tenure: &watch::Receiver<UnitTenure>, stop: &watch::Receiver<bool>) -> Self {
        Self {
            tenure: tenure.clone(),
            stop: stop.clone(),
        }
    }

    /// Whether the unit was told that it ends.
    fn ends(&self) -> bool {
        UnitTenure::ends(&self.tenure)
    }

    /// Whether the unit was told to stop. A domain that is gone tells it as well.
    fn is_stopping(&self) -> bool {
        *self.stop.borrow() || self.stop.has_changed().is_err()
    }

    /// Waits until the unit is told to end or to stop.
    async fn ended(&self) {
        let mut stop = self.stop.clone();
        nervix_primitives::select! {
            () = UnitTenure::until_it_ends(&self.tenure) => {}
            () = wait_for_shutdown(&mut stop) => {}
        }
    }
}

/// Where a question about a batch's activity stands after one answer of the branch's
/// parametrizer partition owner.
enum ActivityStep {
    /// The question is settled.
    Settled(BranchActivityRecord),
    /// A planned move takes the partition to another node, the owner records nothing until the
    /// move ends, and the question watched everything that can end it.
    Resting(PartitionMoveWait),
    /// The question is asked again at once.
    Again,
    /// The question is asked again after the ownership-handoff poll interval.
    Later,
}

/// One question about a batch's activity: the report, and what it watches of a planned move of the
/// partition.
struct ActivityQuestion<'a> {
    activity: ProcessorInputActivity<'a>,
    ending: UnitEndSignals,
    watched: Option<PartitionMoveWait>,
}

impl<'a> ActivityQuestion<'a> {
    fn new(activity: ProcessorInputActivity<'a>, ending: UnitEndSignals) -> Self {
        Self {
            activity,
            ending,
            watched: None,
        }
    }

    /// Asks the owner once and says where the question stands.
    ///
    /// The owner records the input against the branch's incarnation, or refuses it once it removed
    /// or replaced the branch. A unit that was told to hand over, or to end with its processor,
    /// asks once more after a refusal. If the owner then rests for a move, was replaced or has
    /// left, the batch goes to its branch all the same: this node may install the partition's next
    /// owner only once the unit has ended, or not at all. A unit that ends or stops waits for no
    /// move. Any other refusal is asked again after the ownership-handoff poll interval, as long as
    /// this node's view of the partition still names the incarnation.
    async fn ask(&mut self, runtime: &Runtime) -> ActivityStep {
        let ProcessorInputActivity {
            domain,
            parametrizer,
            key,
            scope,
            incarnation,
            accepted_at,
        } = self.activity;
        // Read before the question, so a unit asks once more after it was told to end.
        let ends = self.ending.ends();
        let refusal = match runtime
            .report_branch_activity(
                domain,
                parametrizer,
                key,
                incarnation,
                nervix_interconnect::BranchActivitySource::ProcessorInput,
                accepted_at,
            )
            .await
        {
            Ok(()) => return ActivityStep::Settled(BranchActivityRecord::Recorded),
            Err(refusal) => refusal,
        };
        if !ends && self.ending.ends() {
            return ActivityStep::Again;
        }
        let error = if ends || self.ending.is_stopping() {
            refusal
        } else {
            let moving = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a batch asks about a move only when it meets a partition that is moving",
                runtime.partition_move(self.watched.take(), refusal)
            )
            .await;
            match moving {
                Ok(PartitionMove::Found(found)) => {
                    self.watched = found;
                    return ActivityStep::Again;
                }
                Ok(PartitionMove::Underway(partition_move)) => {
                    return ActivityStep::Resting(partition_move);
                }
                Err(error) => error,
            }
        };
        if runtime
            .refresh_branch_partition_view(domain, parametrizer, key)
            .await
            .is_ok()
            && let Ok(decision) = runtime.entrypoint_branch_incarnation(domain, parametrizer, key)
            && decision != Some(incarnation)
        {
            return ActivityStep::Settled(BranchActivityRecord::Refused(
                error.change_context(ProcessorBranchTaskError::OwnerDecision { branch: scope }),
            ));
        }
        if ends && !BranchOwnershipError::same_owner_may_answer(&error) {
            tracing::debug!(
                domain = domain.as_str(),
                branch = %scope,
                error = %format_args!("{error:#}"),
                "a processor unit that ends delivers its input without a recorded activity"
            );
            return ActivityStep::Settled(BranchActivityRecord::Unrecorded);
        }
        tracing::debug!(
            domain = domain.as_str(),
            branch = %scope,
            error = %format_args!("{error:#}"),
            "processor branch activity will retry after owner handoff"
        );
        ActivityStep::Later
    }
}

/// Waits the ownership-handoff poll interval before a question about a batch's activity is asked
/// again.
async fn wait_to_ask_again(runtime: &Runtime) {
    nervix_primitives::declare_timer!(
        retry,
        "Retry reporting processor branch activity after an owner or transport failure",
        setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
            runtime.branch_follow_retry_interval(),
        )
    )
    .await;
}

/// The scope of one processor input's activity report: which branch of which partition, the
/// lifetime the unit follows, and the domain time the unit accepted the input at.
struct ProcessorInputActivity<'a> {
    domain: &'a DomainName,
    parametrizer: &'a ParametrizerName,
    key: &'a BranchKey,
    scope: BranchScope,
    incarnation: u64,
    accepted_at: Timestamp,
}

impl OwedActivityReport {
    /// Sends `activity`'s report on a task of its own, which asks until the owner recorded it,
    /// refused it, or the unit's end settled it.
    ///
    /// The branch holds the batch while the report waits, so a planned move that keeps the owner
    /// from recording it is waited out here, beside the unit's other work, until the move ends or
    /// the unit is told to end or to stop. Asking again then finds out where the report stands.
    fn send(
        runtime: &Runtime,
        activity: &ProcessorInputActivity<'_>,
        ending: UnitEndSignals,
    ) -> Self {
        let runtime = runtime.clone();
        let domain = activity.domain.clone();
        let parametrizer = activity.parametrizer.clone();
        let key = activity.key.clone();
        let ProcessorInputActivity {
            scope,
            incarnation,
            accepted_at,
            ..
        } = *activity;
        Self(AbortOnDropHandle::new(nervix_primitives::task::spawn(
            async move {
                let activity = ProcessorInputActivity {
                    domain: &domain,
                    parametrizer: &parametrizer,
                    key: &key,
                    scope,
                    incarnation,
                    accepted_at,
                };
                let mut question = ActivityQuestion::new(activity, ending);
                loop {
                    nervix_primitives::task::consume_budget().await;
                    match question.ask(&runtime).await {
                        ActivityStep::Settled(record) => return record,
                        ActivityStep::Resting(mut partition_move) => {
                            nervix_primitives::select! {
                                biased;
                                () = question.ending.ended() => {}
                                () = nervix_primitives::expect_lint!(
                                    nervix::lifecycle_call,
                                    "a report waits here only when it meets a partition that is \
                                     moving to another node",
                                    partition_move.ended()
                                ) => {}
                            }
                            question.watched = Some(partition_move);
                        }
                        ActivityStep::Again => {}
                        ActivityStep::Later => wait_to_ask_again(&runtime).await,
                    }
                }
            },
        )))
    }

    /// The owner's answer, once it arrives. A report's panic ends the process, so its join ends
    /// otherwise only when the runtime shuts down and cancels it.
    pub(super) async fn answer(&mut self, scope: BranchScope) -> BranchActivityRecord {
        match (&mut self.0).await {
            Ok(record) => record,
            Err(cancelled) => {
                BranchActivityRecord::Refused(Report::new(cancelled).change_context(
                    ProcessorBranchTaskError::ActivityReportEnded { branch: scope },
                ))
            }
        }
    }
}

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
        let Some((effective_key, followed)) = self.follow_owner(parametrizer, key).await else {
            // A complete current-owner table says this branch was removed while its input was in
            // flight.
            return BatchBranch::Ended(Report::new(ProcessorBranchTaskError::OwnerDecision {
                branch: BranchScope::from(key),
            }));
        };
        let activity = ProcessorInputActivity {
            domain: self.domain,
            parametrizer,
            key: &effective_key,
            scope: BranchScope::from(&effective_key),
            incarnation: followed.incarnation,
            accepted_at,
        };
        let ending = UnitEndSignals::new(self.tenure, self.stop);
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
    ///
    /// During a partition transition, a result that left a former partition right before its key
    /// moved to another partition still carries the former epoch's origin. If the former partition
    /// no longer names the key, fall back to the partition that now holds the moved pre-transition
    /// incarnation so the in-flight result is not lost.
    async fn follow_owner(
        &self,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> Option<(BranchKey, LiveBranch)> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Ok(Some(followed)) =
                self.runtime_handle
                    .live_branch(self.domain, parametrizer, key)
            {
                return Some((key.clone(), followed));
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
                        if let Some(followed) = decision {
                            return Some((key.clone(), followed));
                        }
                        if let Some(transition) = self.template.partition_transition.as_ref()
                            && key
                                .inherited_origin()
                                .is_some_and(|origin| origin.epoch < transition.epoch)
                            && let Some(moved) = self
                                .runtime_handle
                                .moved_branch_for_former_origin(self.domain, transition, key)
                                .await
                        {
                            return Some(moved);
                        }
                        return None;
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
