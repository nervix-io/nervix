//! When the replicas of a unit have what the unit took over from another one.
//!
//! A unit that takes a key over has the key's former holder drop its copy at the end. Until the
//! unit's own replicas have the key, the holder's copy is the only one on another server.
//!
//! Layer: data plane.
//! - **Owns.** Whether each replica the committed schedule gives a unit confirmed what the unit took
//!   over, the wait until each has, which copies the replicas are asked to report for it, and
//!   whether a changed schedule leaves that true.
//! - **Depends on.** Published state assignments, the routes of replicated states, the catalog of a
//!   unit's branch checkpoints and what replicas confirmed.
//! - **Must not know.** Who held a key before, how a holder is asked to forget one, how a copy
//!   reaches a replica, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit waits for its replicas once for each key it took over from another unit"
    )
)]

use std::collections::BTreeSet;

use nervix_checkpoint_replication::ReplicaConfirmations;
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, CancellationToken, futures::Notified, watch};

use super::{
    super::{
        BranchKey, Runtime, RuntimeStatePlacement, branch_checkpoint_catalog::StartingCopy,
        branch_lifecycle_state::ReplicatedBranchLifecycle,
    },
    routing::{ReplicatedState, StateReplicationRouting},
};

/// What a unit took over from another one, as the unit's replicas copy it.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct TakenOver {
    /// Places the state of the unit whose checkpoints name what it took over.
    checkpoint: RuntimeStatePlacement,
    /// The first revision of that state that does.
    since: u64,
    contents: TakenContents,
}

/// Where the unit keeps what it took over.
#[derive(Debug, Clone)]
enum TakenContents {
    /// In the checkpoint itself, as a relay keeps a row and a parametrizer's partition the lifetime
    /// of a branch.
    Within,
    /// In a state of its own, as a processor keeps the state of this branch. The checkpoint is the
    /// unit's branch lifecycle, which only names the branch.
    Beside(BranchKey),
}

impl TakenOver {
    /// What the checkpoints of `state` hold from revision `since` on.
    pub(in crate::runtime) fn within(state: RuntimeStatePlacement, since: u64) -> Self {
        Self {
            checkpoint: state,
            since,
            contents: TakenContents::Within,
        }
    }

    /// The branch of `key`, which the unit's branch lifecycle, placed by `lifecycle`, names from
    /// revision `since` on.
    pub(in crate::runtime) fn branch(
        lifecycle: RuntimeStatePlacement,
        since: u64,
        key: BranchKey,
    ) -> Self {
        Self {
            checkpoint: lifecycle,
            since,
            contents: TakenContents::Beside(key),
        }
    }
}

/// Which replicas have what a unit took over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum HeldBy {
    /// Nobody has to have it: the node belongs to no cluster, or nothing of it is lost with the
    /// unit.
    Nobody,
    Replicas(ConfirmedReplicas),
}

/// The replicas that confirmed what a unit took over. They are all the replicas the unit had then,
/// which can be none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ConfirmedReplicas {
    /// Places the state of the unit whose replicas they are.
    unit: RuntimeStatePlacement,
    replicas: BTreeSet<ClusterNodeName>,
}

impl HeldBy {
    /// Which replicas have this as well as `other`, which the same unit took over.
    pub(in crate::runtime) fn along_with(self, other: Self) -> Self {
        match (self, other) {
            (Self::Nobody, held) | (held, Self::Nobody) => held,
            (Self::Replicas(mut held), Self::Replicas(other)) => {
                held.replicas
                    .retain(|replica| other.replicas.contains(replica));
                Self::Replicas(held)
            }
        }
    }
}

/// What a wait for a unit's replicas does while the unit, which this node owns, has no copy of the
/// branch it took over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum WhileMissing {
    /// It goes on. A step of the unit can bring the branch back, and when none does, nobody has to
    /// be asked for anything: the holder drops its copy of a branch that ended by itself.
    Wait,
    /// It ends, because something else waits behind it.
    GiveUp,
}

impl Runtime {
    /// The replicas that have `taken`, when every one that the committed schedule gives the unit
    /// confirmed it, as far as this node knows now. They need not report it again then.
    ///
    /// A node that no longer owns the unit gets nothing: the unit's next owner may lack what this
    /// node took over.
    pub(in crate::runtime) fn replicas_holding(&self, taken: &TakenOver) -> Option<HeldBy> {
        match self.unit_replicas() {
            Some(replicas) => replicas.look_for(taken),
            None => Some(HeldBy::Nobody),
        }
    }

    /// Has the replicas of the unit report whether they have `taken`, unless each has confirmed it.
    /// A unit that waits for one branch after another asks about all of them first, so that the
    /// reports about all of them come together.
    ///
    /// The question stands until a wait or a look finds that the replicas have the branch, or until
    /// the branch ends.
    pub(in crate::runtime) fn ask_replicas_about(&self, taken: &TakenOver) {
        if let Some(replicas) = self.unit_replicas() {
            replicas.ask_about(taken);
        }
    }

    /// Waits until each replica of the unit confirmed `taken`, and returns them. Returns nothing
    /// when `ended`, the end of the unit's part in the takeover, comes first, and when the unit has
    /// no copy of the branch and `missing` has the wait give up then.
    ///
    /// The wait follows the schedule: a replica that takes the place of another one has to confirm
    /// `taken` itself. One that lives but is slow costs time only.
    pub(in crate::runtime) async fn until_replicas_hold(
        &self,
        taken: &TakenOver,
        missing: WhileMissing,
        ended: &CancellationToken,
    ) -> Option<HeldBy> {
        let Some(replicas) = self.unit_replicas() else {
            return Some(HeldBy::Nobody);
        };
        replicas
            .until_they_hold(taken, missing, self.state_assignment_publications(), ended)
            .await
    }

    /// Whether the replicas in `held` still are all the replicas the committed schedule gives their
    /// unit, and this node still owns it.
    pub(in crate::runtime) fn is_still_held(&self, held: &HeldBy) -> bool {
        let HeldBy::Replicas(confirmed) = held else {
            return true;
        };
        let Some(replicas) = self.unit_replicas() else {
            return false;
        };
        replicas.are_still(confirmed)
    }

    /// The replicas of the units this node runs, or nothing while the node belongs to no cluster:
    /// it has no replicas then.
    fn unit_replicas(&self) -> Option<UnitReplicas<'_>> {
        let dispatcher = self.inner.remote_dispatcher.load_full()?;
        Some(UnitReplicas {
            routing: &self.inner.state_replication_routing,
            local: dispatcher.local_node_id().clone(),
        })
    }
}

/// The replicas of the units that one node runs.
struct UnitReplicas<'a> {
    routing: &'a StateReplicationRouting,
    local: ClusterNodeName,
}

/// What each replica needs of the branch a unit took over, beside the unit's checkpoint.
enum BranchCopy {
    /// Nothing more: the checkpoint holds it all, or the branch had nothing to keep when the unit
    /// took it over.
    Nothing,
    /// Not even the checkpoint: the unit's branches keep no state that replicas copy, so nothing of
    /// a branch is lost with its unit.
    Stateless,
    /// A copy that this node does not have now, because the branch ended here or a step of its unit
    /// is changing it. A step that leaves the branch another state changes the unit's lifecycle
    /// too, so the replicas' next report about that wakes a wait.
    Missing,
    /// The copy that the branch started from here, or a later one.
    ///
    /// The one it started from is at least as new as the one the unit took over. A branch in use
    /// publishes newer copies all the time. Whoever asked for the newest one each time could trail
    /// it for good.
    Published {
        confirmations: ReplicaConfirmations,
        revision: u64,
    },
}

impl BranchCopy {
    /// Whether each of `replicas` has what it needs of the branch.
    fn is_held_by(&self, replicas: &BTreeSet<ClusterNodeName>) -> bool {
        match self {
            Self::Nothing | Self::Stateless => true,
            Self::Missing => false,
            Self::Published {
                confirmations,
                revision,
            } => confirmations.cover(replicas, *revision),
        }
    }
}

impl UnitReplicas<'_> {
    /// Looks as [`Runtime::replicas_holding`] says.
    fn look_for(&self, taken: &TakenOver) -> Option<HeldBy> {
        let held = self.holding_now(taken)?;
        self.end_question(taken);
        Some(held)
    }

    /// Asks as [`Runtime::ask_replicas_about`] says.
    fn ask_about(&self, taken: &TakenOver) {
        if self.holding_now(taken).is_none() {
            self.expect_reports(taken);
        }
    }

    /// Takes back what the replicas were asked about the branch in `taken`, because they have it.
    ///
    /// The schedule may have replaced one of them since that was found, and another wait for the
    /// same branch may have asked the new one already. So they are asked again unless they still
    /// have it.
    fn end_question(&self, taken: &TakenOver) {
        if let Some(Beside { branch, lifecycle }) = self.lifecycle_beside(taken) {
            lifecycle.catalog().end_wait(&branch);
        }
        self.ask_about(taken);
    }

    /// Waits as [`Runtime::until_replicas_hold`] says. `assignments` announces every assignment
    /// this node publishes.
    ///
    /// A wait that ends without an answer leaves the question to whoever else waits for the branch.
    async fn until_they_hold(
        &self,
        taken: &TakenOver,
        missing: WhileMissing,
        assignments: watch::Receiver<u64>,
        ended: &CancellationToken,
    ) -> Option<HeldBy> {
        let held = self.next_answer(taken, missing, assignments, ended).await?;
        self.end_question(taken);
        Some(held)
    }

    async fn next_answer(
        &self,
        taken: &TakenOver,
        missing: WhileMissing,
        mut assignments: watch::Receiver<u64>,
        ended: &CancellationToken,
    ) -> Option<HeldBy> {
        loop {
            nervix_primitives::task::consume_budget().await;
            // The wait registers for whatever can change the answer before it reads the answer: it
            // marks the assignments announced so far as seen, and a wait for a report is registered
            // as soon as it is made. It looks at the branch after it registered for reports about
            // the checkpoint, because one of those follows every change of the branch's state.
            assignments.borrow_and_update();
            let checkpoint = self.confirmations(&taken.checkpoint);
            let checkpoint_report = checkpoint.as_ref().map(next_report);
            let branch = self.branch_copy(taken);
            let branch_report = match &branch {
                BranchCopy::Published { confirmations, .. } => Some(next_report(confirmations)),
                BranchCopy::Nothing | BranchCopy::Stateless | BranchCopy::Missing => None,
            };
            let assigned = self.assigned(&taken.checkpoint);
            if assigned.is_none() {
                // A later schedule took the unit from this node. Its next owner must make a new
                // replica check in its own history, so this wait cannot settle the old claim.
                return None;
            }
            let held = Self::holding(taken, assigned, checkpoint.as_ref(), &branch);
            if held.is_some() {
                return held;
            }
            if let (BranchCopy::Missing, WhileMissing::GiveUp) = (&branch, missing) {
                return None;
            }
            // The wait for the reports that this brings is registered above.
            self.expect_reports(taken);
            nervix_primitives::select! {
                // Where a report arrives together with the end, the end decides.
                biased;
                () = ended.cancelled() => return None,
                changed = assignments.changed() => {
                    if changed.is_err() {
                        // The runtime that publishes the assignments is gone.
                        return None;
                    }
                }
                () = made(checkpoint_report) => {}
                () = made(branch_report) => {}
            }
        }
    }

    /// The replicas that have `taken` as far as this node knows now, or nothing while one that the
    /// unit has does not.
    fn holding_now(&self, taken: &TakenOver) -> Option<HeldBy> {
        let assigned = self.assigned(&taken.checkpoint);
        let checkpoint = self.confirmations(&taken.checkpoint);
        let branch = self.branch_copy(taken);
        Self::holding(taken, assigned, checkpoint.as_ref(), &branch)
    }

    /// `assigned`, the replicas the unit of `taken` has while this node owns it, when each confirmed
    /// `taken`: the unit's checkpoint, by what `checkpoint` says, and `branch`.
    fn holding(
        taken: &TakenOver,
        assigned: Option<BTreeSet<ClusterNodeName>>,
        checkpoint: Option<&ReplicaConfirmations>,
        branch: &BranchCopy,
    ) -> Option<HeldBy> {
        let assigned = assigned?;
        if let BranchCopy::Stateless = branch {
            return Some(HeldBy::Nobody);
        }
        if !assigned.is_empty()
            && !(checkpoint?.cover(&assigned, taken.since) && branch.is_held_by(&assigned))
        {
            return None;
        }
        Some(HeldBy::Replicas(ConfirmedReplicas {
            unit: taken.checkpoint.clone(),
            replicas: assigned,
        }))
    }

    /// The replicas the committed schedule gives the unit whose state `checkpoint` places, while
    /// this node owns it.
    fn assigned(&self, checkpoint: &RuntimeStatePlacement) -> Option<BTreeSet<ClusterNodeName>> {
        let assignment = self.routing.assignment(checkpoint)?.load_full()?;
        assignment.owned_replicas(checkpoint, &self.local).cloned()
    }

    /// Whether the unit has no other replicas now than those in `confirmed`, and this node still
    /// owns it.
    fn are_still(&self, confirmed: &ConfirmedReplicas) -> bool {
        match self.assigned(&confirmed.unit) {
            Some(assigned) => assigned.is_subset(&confirmed.replicas),
            None => false,
        }
    }

    /// What the replicas report about the state `placement` places, or nothing once this node let
    /// go of that state.
    fn confirmations(&self, placement: &RuntimeStatePlacement) -> Option<ReplicaConfirmations> {
        let state = self.routing.resolve(placement)?.state()?;
        Some(state.replication().confirmations())
    }

    /// The branch lifecycle of the unit in `taken`, as this node holds it, when the unit keeps the
    /// branch it took over beside its checkpoint.
    ///
    /// Whoever takes it lets go of it before it waits: the lifecycle's last owner ends the unit's
    /// offers of changed branches.
    fn lifecycle_beside(&self, taken: &TakenOver) -> Option<Beside> {
        let TakenContents::Beside(key) = &taken.contents else {
            return None;
        };
        let state = self.routing.resolve(&taken.checkpoint)?.state()?;
        let ReplicatedState::BranchLru(lifecycle) = state.as_ref() else {
            return None;
        };
        Some(Beside {
            branch: Some(key.clone()),
            lifecycle: lifecycle.clone(),
        })
    }

    /// Has the replicas report what they hold of the branch in `taken` until
    /// [`Self::end_question`] takes that back. A replica that has a copy already reports it only
    /// when it is asked. What asks it is an offer that also names the unit's newest lifecycle, so a
    /// replica that lacks the one that names the branch takes that too.
    fn expect_reports(&self, taken: &TakenOver) {
        if let Some(Beside { branch, lifecycle }) = self.lifecycle_beside(taken) {
            lifecycle.catalog().begin_wait(&branch);
        }
    }

    /// What the replicas need of the branch in `taken`.
    fn branch_copy(&self, taken: &TakenOver) -> BranchCopy {
        if let TakenContents::Within = &taken.contents {
            return BranchCopy::Nothing;
        }
        let Some(Beside { branch, lifecycle }) = self.lifecycle_beside(taken) else {
            return BranchCopy::Missing;
        };
        if !lifecycle.offers_changed_branches() {
            return BranchCopy::Stateless;
        }
        let Some(StartingCopy { state, revision }) = lifecycle.catalog().starting_copy(&branch)
        else {
            return BranchCopy::Missing;
        };
        if revision == 0 {
            return BranchCopy::Nothing;
        }
        let placement = RuntimeStatePlacement {
            state,
            branch_key: branch,
            ..taken.checkpoint.clone()
        };
        match self.confirmations(&placement) {
            Some(confirmations) => BranchCopy::Published {
                confirmations,
                revision,
            },
            None => BranchCopy::Missing,
        }
    }
}

/// The branch a unit took over and the lifecycle that names it.
struct Beside {
    branch: Option<BranchKey>,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
}

/// The wait for the next report about one state. Making it registers it, so a report that comes
/// before it is awaited is not missed.
fn next_report(confirmations: &ReplicaConfirmations) -> Notified<'_> {
    confirmations.changed().notified()
}

/// Waits for `report`, and for ever when there is nothing to report about.
async fn made(report: Option<Notified<'_>>) {
    match report {
        Some(report) => report.await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "replica_confirmation_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "replica_confirmation_shuttle_tests.rs"]
mod shuttle_tests;
