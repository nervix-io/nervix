//! A route's question to the owner of a branch's partition, and what settles it when the route
//! ends.
//!
//! Layer: data plane.
//!
//! - **Owns.** Asking a partition's owner to place a key or to take a branch's activity, asking
//!   again after a failure, and what decides instead of the owner once the route is ending.
//! - **Depends on.** The partition's owner, the wait for a planned move of the partition, this
//!   node's table of it and what the route was told about its end.
//! - **Must not know.** Records, acknowledgements, branch execution, Plexus text or placement
//!   computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::RetryEnd;

use super::*;
use crate::runtime::parametrizer_partition::BranchOwnershipError;

/// What a route does with a batch once its question about the batch's branch has ended.
#[derive(Debug)]
pub(super) enum RouteBranch {
    /// The branch lives and takes the batch, which it counts from now on.
    Held(BranchHold),
    /// The route is ending, and this node's table does not name the branch. The route refuses the
    /// batch and goes on with its next one.
    Unnamed(Report<BranchOwnershipError>),
    /// An in-place swap woke this question on a resting owner; carry the batch to the local
    /// replacement route so it places under the new schedule once this node switches.
    Carry,
    /// An enforced stop ended the route, which refuses the batch and everything else it holds.
    Enforced,
}

/// What became of a route's report that a branch took input.
#[derive(Debug)]
pub(super) enum ReportedActivity {
    /// The owner took the report, or the route's end settled the question.
    Settled(RouteBranch),
    /// The owner does not hold the reported lifetime. The branch that its table names for the key
    /// now counts the input, if there is one.
    Changed(error_stack::Result<Option<BranchHold>, BranchOwnershipError>),
}

/// What the owner made of one report.
enum OwnersWord {
    /// It holds the reported lifetime and took the activity.
    Taken,
    /// It does not hold the reported lifetime.
    Changed,
}

/// How one attempt to ask the owner ended.
enum Attempt<T> {
    Answered(T),
    /// The question failed, and the owner is asked again.
    Failed,
    /// The route is ending and waits for the owner no longer.
    Abandoned,
}

/// A route's question about the branch of one key.
///
/// While the route runs, it asks until the owner answers, however long the owner is away or rests
/// for a planned move of the partition. Once the route's stop has begun, the stop decides how long
/// the route still asks, because the operation that waits for the route can be the one that holds
/// back the owner's successor.
pub(super) struct OwnerQuestion<'a> {
    pub(super) runtime_handle: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) ingestor: &'a IngestorName,
    pub(super) parametrizer: &'a ParametrizerName,
    pub(super) key: &'a BranchKey,
    pub(super) accepted_at: Timestamp,
    /// What the route was told about its end.
    pub(super) ending: &'a watch::Receiver<RouteEnding>,
}

impl OwnerQuestion<'_> {
    /// Asks the owner to place the key, and counts the input in the branch it placed.
    pub(super) async fn place(&self) -> RouteBranch {
        let request = self.runtime_handle.next_branch_place_request();
        loop {
            nervix_primitives::task::consume_budget().await;
            let placement = self.runtime_handle.ask_partition_owner(
                || {
                    self.runtime_handle.place_entrypoint_input(
                        self.domain,
                        self.parametrizer,
                        self.key,
                        self.accepted_at,
                        request,
                    )
                },
                self.told_to_leave(),
            );
            match self.attempt("place", placement).await {
                Attempt::Answered(_) if self.is_enforced() => return RouteBranch::Enforced,
                Attempt::Answered(hold) => return RouteBranch::Held(hold),
                Attempt::Failed => {}
                Attempt::Abandoned => return self.decide_without_owner(),
            }
        }
    }

    /// Tells the owner that the branch of `hold` took input. The branch counts the input while the
    /// owner is told, so once the owner has recorded the report, no scan can find the branch
    /// drained before the input is through.
    pub(super) async fn report(&self, hold: BranchHold) -> ReportedActivity {
        let incarnation = hold.branch().incarnation();
        loop {
            nervix_primitives::task::consume_budget().await;
            match self
                .attempt("activity", self.report_once(incarnation))
                .await
            {
                Attempt::Answered(OwnersWord::Taken) => {
                    return ReportedActivity::Settled(RouteBranch::Held(hold));
                }
                Attempt::Answered(OwnersWord::Changed) => {
                    return ReportedActivity::Changed(self.runtime_handle.count_entrypoint_input(
                        self.domain,
                        self.parametrizer,
                        self.key,
                    ));
                }
                Attempt::Failed => {}
                Attempt::Abandoned => {
                    return ReportedActivity::Settled(self.decide_without_owner());
                }
            }
        }
    }

    /// Reports the activity, once more after each planned move that kept the owner from taking it.
    /// A failure can mean that the owner no longer holds the lifetime, so the owner's table is read
    /// again before the report counts as failed.
    async fn report_once(
        &self,
        incarnation: u64,
    ) -> error_stack::Result<OwnersWord, BranchOwnershipError> {
        let reported = self
            .runtime_handle
            .ask_partition_owner(
                || {
                    self.runtime_handle.report_branch_activity(
                        self.domain,
                        self.parametrizer,
                        self.key,
                        incarnation,
                        self.accepted_at,
                    )
                },
                self.told_to_leave(),
            )
            .await;
        let error = match reported {
            Ok(()) => return Ok(OwnersWord::Taken),
            Err(error) => error,
        };
        if self.ending.borrow().stop() == Some(RouteStop::ReplaceInPlace) {
            return Err(error);
        }
        if self
            .runtime_handle
            .refresh_branch_partition_view(self.domain, self.parametrizer, self.key)
            .await
            .is_err()
        {
            return Err(error);
        }
        let decision = self.runtime_handle.entrypoint_branch_incarnation(
            self.domain,
            self.parametrizer,
            self.key,
        );
        if let Ok(Some(current)) = &decision
            && *current == incarnation
        {
            return Err(error);
        }
        Ok(OwnersWord::Changed)
    }

    /// Asks `question` once, for as long as the route's end leaves it to the owner. After a failure
    /// that the owner is asked about again, it first waits for the retry interval.
    async fn attempt<T>(
        &self,
        subject: &'static str,
        question: impl Future<Output = error_stack::Result<T, BranchOwnershipError>>,
    ) -> Attempt<T> {
        let answer = nervix_primitives::select! {
            biased;
            answer = question => answer,
            () = self.cut_by_end() => return Attempt::Abandoned,
        };
        let error = match answer {
            Ok(answer) => return Attempt::Answered(answer),
            Err(error) => error,
        };
        if !self.asks_again_after(&error) {
            return Attempt::Abandoned;
        }
        if matches!(
            error.current_context(),
            BranchOwnershipError::Refused(
                nervix_interconnect::RemoteOperationFailure::Rejected { .. }
            )
        ) {
            tracing::debug!(
                domain = self.domain.as_str(),
                ingestor = self.ingestor.as_str(),
                error = %format_args!("{error:#}"),
                "branch {subject} will retry after owner handoff"
            );
        } else {
            self.runtime_handle.events().report_error(format!(
                "branch {subject} for '{}' in domain '{}' will retry: {error:#}",
                self.ingestor.as_str(),
                self.domain.as_str(),
            ));
        }
        nervix_primitives::select! {
            () = nervix_primitives::declare_timer!(
                retry,
                "Retry asking the owner of a branch's partition after an owner or transport failure",
                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                    self.runtime_handle.branch_follow_retry_interval()
                )
            ) => Attempt::Failed,
            () = self.cut_by_end() => Attempt::Abandoned,
        }
    }

    /// Whether the route asks the owner again after a question failed with `error`.
    fn asks_again_after(&self, error: &Report<BranchOwnershipError>) -> bool {
        let stop = self.ending.borrow().stop();
        match stop {
            None => true,
            // A change of a running domain refuses nothing it accepted while the cluster is
            // healthy, so a live owner is asked again however the question failed. An owner whose
            // node has left the cluster, or runs no graph because it could not build the committed
            // ones, answers no later question, and the schedule that names its successor waits for
            // this very change.
            Some(RouteStop::Finish) => {
                let owner_runs_graphs = !matches!(
                    error.current_context(),
                    BranchOwnershipError::OwnerRunsNoGraph
                );
                owner_runs_graphs
                    && !matches!(
                        RetryEnd::after(error),
                        Some(RetryEnd::MemberLeft | RetryEnd::TransportStopped)
                    )
            }
            // The owner may already run the domain's next plan, or have stopped serving this one,
            // and refuse every later question the same way. An in-place swap carries the batch to
            // its local replacement instead of retrying on the outgoing route.
            Some(RouteStop::ReplaceInPlace | RouteStop::FinishWithDomain | RouteStop::Now) => false,
        }
    }

    /// Waits until the route's end no longer leaves an open question to the owner. An enforced stop
    /// waits for no answer. Every other stop waits for one while this node can still ask.
    async fn cut_by_end(&self) {
        let mut ending = self.ending.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            let stop = ending.borrow_and_update().stop();
            let cut = match stop {
                None => false,
                Some(RouteStop::Now) => true,
                Some(
                    RouteStop::Finish | RouteStop::ReplaceInPlace | RouteStop::FinishWithDomain,
                ) => !self.can_ask(),
            };
            if cut {
                return;
            }
            if ending.changed().await.is_err() {
                // The runtime that owned the route is gone without asking for an ending, so the
                // route finishes what it holds, and nothing ends an open question early.
                if self.can_ask() {
                    std::future::pending::<()>().await;
                }
                return;
            }
        }
    }

    /// Waits until the route is told to end because its domain leaves this node, or to end at once.
    /// A question waits for no planned move from then on: the operation that ends the route can be
    /// what keeps the move from ending on this node. A route that ends with a change of its running
    /// domain waits the move out, since it refuses nothing it accepted while the cluster is healthy.
    async fn told_to_leave(&self) {
        let mut ending = self.ending.clone();
        let told = ending
            .wait_for(|ending| match ending.stop() {
                Some(RouteStop::ReplaceInPlace | RouteStop::FinishWithDomain | RouteStop::Now) => {
                    true
                }
                Some(RouteStop::Finish) | None => false,
            })
            .await
            .is_ok();
        if !told {
            // The runtime that owned the route is gone without asking for an ending.
            std::future::pending::<()>().await;
        }
    }

    /// Whether this node still knows whom to ask about the branch.
    fn can_ask(&self) -> bool {
        self.runtime_handle
            .can_ask_partition_owner(self.domain, self.parametrizer, self.key)
    }

    /// Whether an enforced stop ends the route now.
    fn is_enforced(&self) -> bool {
        *self.ending.borrow() == RouteEnding::Ending(RouteStop::Now)
    }

    /// What becomes of the batch when the route's end settles the question: an enforced end refuses
    /// everything the route holds, and otherwise this node's own table decides.
    fn decide_without_owner(&self) -> RouteBranch {
        if self.is_enforced() {
            return RouteBranch::Enforced;
        }
        if self.ending.borrow().stop() == Some(RouteStop::ReplaceInPlace) {
            return RouteBranch::Carry;
        }
        match self.runtime_handle.count_input_of_ending_route(
            self.domain,
            self.parametrizer,
            self.key,
        ) {
            Ok(hold) => RouteBranch::Held(hold),
            Err(error) => RouteBranch::Unnamed(error),
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
