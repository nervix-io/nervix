//! Layer: data plane.
//! Owns: what the replica task of one branch-keyed entity knows of the branch checkpoints it keeps
//! current: the owner's catalog as far as the task read it, what this node holds of each branch,
//! the branches the task still has to fetch or acknowledge, and whether one of them waits for this
//! node's next schedule.
//! May depend on: catalog pages, the owner's announcements, the branches a lifecycle names, and
//! typed branch keys.
//! Must not know: how a page, an announcement or a checkpoint travels, how a checkpoint is
//! installed or stored, what a schedule says, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use ahash::HashMap;
use meticulous::OptionExt as _;
use nervix_interconnect::{BranchCheckpointCursor, RuntimeState};
use nervix_models::CheckpointRevision;

use super::super::{
    BranchKey,
    branch_checkpoint_catalog::{CatalogedCheckpoint, CheckpointListing, CheckpointPage},
    branch_lifecycle_state::{AnnouncedCheckpoint, NamedBranches, ReplicatedBranchLifecycle},
    unit_sync::BranchRound,
};

/// What the replica task of one branch-keyed entity knows of the entity's branch checkpoints.
///
/// The task owns it alone, so nothing it records is shared or locked. A round of the task reads
/// the owner's catalog from the cursor kept here, takes the owner's announcements, plans a step for
/// each branch that may lag, and settles each step with what happened. A branch nothing changed
/// for is never looked at, so a round in which no branch changed plans nothing.
#[derive(Debug, Default)]
pub(super) struct ReplicaBranchCheckpoints {
    /// Where the task stands in the owner's catalog, absent before it read the catalog.
    cursor: Option<BranchCheckpointCursor>,
    /// The owner's catalog as the pages the task read describe it.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    owner: HashMap<Option<BranchKey>, ListedCheckpoint>,
    /// What this node holds of the state each branch had when the task last looked at it. A branch
    /// the task has not looked at since it started is absent: its step reads what this node holds
    /// first.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    held: HashMap<Option<BranchKey>, HeldCheckpoint>,
    /// The branches to look at in the next round, and why.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pending: HashMap<Option<BranchKey>, PendingBranch>,
    /// Whether this node's schedule did not name the state of a step of the last round, either when
    /// the step began or when it installed what it had fetched. Its branch has waited since.
    awaits_schedule: bool,
}

/// One checkpoint the owner holds of a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OwnerCheckpoint {
    state: RuntimeState,
    revision: CheckpointRevision,
}

/// What the owner's catalog lists for one branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ListedCheckpoint {
    newest: OwnerCheckpoint,
    /// Whether the owner waits for this node to say that it holds the checkpoint, which this node
    /// does even when it held it before the catalog was read.
    awaited: bool,
}

/// What this node holds of one state of a branch.
///
/// Revisions order the checkpoints of one state only. A new state of the same branch, such as the
/// guest state a reset starts, numbers its revisions from the beginning, so what this node holds of
/// the state before it says nothing about the new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HeldCheckpoint {
    state: RuntimeState,
    held: Held,
}

/// How much of one state of a branch this node holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Held {
    /// This node holds no checkpoint of the state.
    Nothing,
    /// The owner catalogued the state at this revision, the first one, and had saved nothing of it
    /// when this node asked. So there was nothing to copy, and this node lacks nothing up to there.
    NothingSaved(CheckpointRevision),
    /// This node holds the checkpoint at this revision.
    Revision(CheckpointRevision),
}

/// Why a branch waits to be looked at.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PendingBranch {
    /// The newest checkpoint the owner announced for the branch and waits for this node to
    /// acknowledge.
    announced: Option<OwnerCheckpoint>,
}

/// What the task does for one branch in a round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BranchStep {
    pub(super) branch: Option<BranchKey>,
    /// The state the newest known checkpoint of the branch belongs to.
    pub(super) state: RuntimeState,
    /// What this node holds of that state, when the task already knows. What it does not know is
    /// read from this node's own copy first.
    pub(super) held: Option<Held>,
    /// The newest revision the owner catalogued or announced for the branch.
    pub(super) target: CheckpointRevision,
    /// Whether the owner announced `target`, or lists it as one it waits for. This node then
    /// acknowledges it even when it already holds it.
    pub(super) acknowledge: bool,
}

/// What happened to one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepOutcome {
    /// The step completed, and this node holds this of the state it names afterwards.
    Settled(Held),
    /// This node's schedule names another state for the branch than the step does, such as guest
    /// state of another generation, so the step changed nothing. The next schedule may name the
    /// step's state: each node installs a schedule on its own, so an owner can start a new state,
    /// and catalogue its checkpoint once, before this node knows it. So the branch waits for that
    /// schedule.
    Unscheduled,
    /// This node installed another schedule while the step ran, so it refused the checkpoint the
    /// step had fetched. It was found to hold this before.
    ///
    /// A later schedule may name the state again: an entity swap that fails puts the preceding
    /// schedule back, and the swap is repeated. The owner has nothing more to offer for the branch
    /// then. So the branch is looked at again like one whose step failed, and it waits for the next
    /// schedule too.
    Overtaken(Held),
    /// The step failed before it completed. The branch is looked at again in the next round, with
    /// what this node was found to hold, when the step got that far.
    Failed(Option<Held>),
    /// The copy the step fetched cannot be kept: it arrived damaged, or this node's store did not
    /// take it. The branch is looked at again like one whose step failed, and the replica refuses
    /// the owner's later offers of the entity. This node was found to hold this before.
    NotKept(Held),
}

impl Held {
    /// The revision a request for a newer checkpoint names, nothing when this node holds none.
    pub(super) fn after_revision(self) -> Option<CheckpointRevision> {
        match self {
            Self::Nothing | Self::NothingSaved(_) => None,
            Self::Revision(revision) => Some(revision),
        }
    }

    /// Whether this node lacks nothing the owner had of the state up to `revision`.
    pub(super) fn covers(self, revision: CheckpointRevision) -> bool {
        match self {
            Self::Nothing => false,
            Self::NothingSaved(held) | Self::Revision(held) => held >= revision,
        }
    }
}

impl ReplicaBranchCheckpoints {
    /// Where the task stands in the owner's catalog.
    pub(super) fn cursor(&self) -> Option<BranchCheckpointCursor> {
        self.cursor
    }

    /// Whether a branch waits for the next schedule this node installs, which may name the state
    /// the owner has for it. The owner has nothing more to offer for such a branch.
    pub(super) fn awaits_schedule(&self) -> bool {
        self.awaits_schedule
    }

    /// Forget what the task read of the owner's catalog, because the owner holds no branch state
    /// of the entity any more.
    pub(super) fn forget_owner(&mut self) {
        self.cursor = None;
        self.owner.clear();
    }

    /// Apply one page of the owner's catalog, and look at every branch it revised. Returns whether
    /// further changes follow the page.
    pub(super) fn apply(&mut self, listing: CheckpointListing) -> bool {
        let page = match listing {
            CheckpointListing::Restarted(page) => {
                self.owner.clear();
                page
            }
            CheckpointListing::Continued(page) => page,
        };
        let CheckpointPage {
            cursor,
            removed,
            revised,
            more,
        } = page;
        for branch in removed {
            self.owner.remove(&branch);
        }
        for CatalogedCheckpoint {
            branch,
            state,
            lineage,
            lsm,
            awaited,
        } in revised
        {
            let newest = OwnerCheckpoint {
                state,
                revision: CheckpointRevision::new(lineage, lsm),
            };
            self.owner
                .insert(branch.clone(), ListedCheckpoint { newest, awaited });
            self.waiting(branch);
        }
        self.cursor = Some(cursor);
        more
    }

    /// Take the owner's announcements: each announced branch is looked at in the next round, and
    /// acknowledged even when this node already holds the announced revision.
    pub(super) fn take_announced(
        &mut self,
        announced: HashMap<Option<BranchKey>, AnnouncedCheckpoint>,
    ) {
        for (branch, checkpoint) in announced {
            let announcement = OwnerCheckpoint {
                state: checkpoint.state,
                revision: checkpoint.revision,
            };
            let pending = self.waiting(branch);
            let newer = match pending.announced {
                Some(earlier) => earlier.revision < announcement.revision,
                None => true,
            };
            if newer {
                pending.announced = Some(announcement);
            }
        }
    }

    /// Follow the lifecycle this node holds from `previous` to `current`: forget what this node
    /// held of the branches `current` no longer names, whose copies it dropped, and look at the
    /// branches the owner catalogued that `current` names for the first time.
    pub(super) fn follow_lifecycle(
        &mut self,
        previous: Option<&NamedBranches>,
        current: &NamedBranches,
    ) {
        self.held
            .retain(|branch, _| Self::may_install(current, branch.as_ref()));
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut newly_named = Vec::new();
        for branch in self.owner.keys() {
            let named_before = match previous {
                Some(previous) => Self::may_install(previous, branch.as_ref()),
                None => false,
            };
            if !named_before && Self::may_install(current, branch.as_ref()) {
                newly_named.push(branch.clone());
            }
        }
        for branch in newly_named {
            self.waiting(branch);
        }
    }

    /// The steps of the next round: one for every waiting branch this node may install a
    /// checkpoint of while `named` is the lifecycle it holds, and that it may not hold at its newest
    /// known revision yet, or that it has to acknowledge because the owner announced it or waits
    /// for it. A waiting branch the lifecycle does not name is dropped: a checkpoint of it would be
    /// refused, and the lifecycle that names it brings it back. A step for a state this node has
    /// recorded nothing of reads its own copy first, whatever it holds of the branch's state before
    /// that one.
    ///
    /// The steps are in the order of the branches' keys, unparametrized work first. The round asks
    /// the owner for their checkpoints in that order, so its requests never follow the order of
    /// the maps above, which every process draws anew.
    pub(super) fn plan(&mut self, named: &NamedBranches) -> Vec<BranchStep> {
        // Every waiting branch is looked at again, so the steps planned here say anew whether one
        // of them waits for a schedule.
        self.awaits_schedule = false;
        let mut steps = Vec::new();
        for (branch, pending) in self.pending.drain() {
            if !Self::may_install(named, branch.as_ref()) {
                continue;
            }
            let listed = self.owner.get(&branch).copied();
            // Revisions order the checkpoints of one state only. An announcement of another state,
            // such as guest state of a generation the catalog has since replaced, never hides the
            // catalogued checkpoint: the catalog lists a checkpoint once, while the owner repeats
            // an announcement until it is acknowledged.
            let newest = match (listed, pending.announced) {
                (Some(listed), Some(announced))
                    if announced.state == listed.newest.state
                        && announced.revision > listed.newest.revision =>
                {
                    announced
                }
                (Some(listed), _) => listed.newest,
                (None, Some(announced)) => announced,
                (None, None) => continue,
            };
            let held = match self.held.get(&branch) {
                Some(known) if known.state == newest.state => Some(known.held),
                Some(_) | None => None,
            };
            let acknowledge =
                pending.announced.is_some() || listed.is_some_and(|listed| listed.awaited);
            if let Some(held) = held
                && held.covers(newest.revision)
                && !acknowledge
            {
                continue;
            }
            steps.push(BranchStep {
                branch,
                state: newest.state,
                held,
                target: newest.revision,
                acknowledge,
            });
        }
        steps.sort_unstable_by(|left, right| {
            BranchKey::canonical_order(&left.branch, &right.branch)
        });
        steps
    }

    /// Record what happened to `step`. The branch of a step that failed, or whose state this node's
    /// schedule does not name, is looked at again in the next round.
    pub(super) fn settle(&mut self, step: BranchStep, outcome: StepOutcome) {
        let (held, looked_at_again) = match outcome {
            StepOutcome::Settled(held) => (Some(held), false),
            StepOutcome::Unscheduled => {
                // An announcement does not wait with its branch. The owner's catalog lists a branch
                // with its state before anything of that state is announced, and the owner offers
                // what changed there. So a state this node's schedule is yet to name waits by its
                // entry, and one without an entry has ended.
                if self.owner.contains_key(&step.branch) {
                    self.waiting(step.branch);
                    self.awaits_schedule = true;
                }
                return;
            }
            StepOutcome::Overtaken(held) => {
                self.awaits_schedule = true;
                (Some(held), true)
            }
            StepOutcome::Failed(held) => (held, true),
            StepOutcome::NotKept(held) => (Some(held), true),
        };
        if let Some(held) = held {
            let state = step.state;
            self.held
                .insert(step.branch.clone(), HeldCheckpoint { state, held });
        }
        if !looked_at_again {
            return;
        }
        let acknowledge = step.acknowledge;
        let announced = OwnerCheckpoint {
            state: step.state,
            revision: step.target,
        };
        let pending = self.waiting(step.branch);
        if acknowledge && pending.announced.is_none() {
            pending.announced = Some(announced);
        }
    }

    /// What this node holds of the entity's branches after a round, for a sync that follows it. The
    /// branches it still lacks are looked at again in the next round.
    pub(super) async fn held_after_round(
        &mut self,
        lifecycle: &ReplicatedBranchLifecycle,
    ) -> BranchRound {
        let held = lifecycle.latest();
        let unnamed = NamedBranches::default();
        let mut list = None;
        let mut named = &unnamed;
        // The round reported a list that does not decode. It names no branch, so it counts as none.
        if let Some(held) = held.as_ref()
            && let Ok(branches) = held.branches()
        {
            list = Some(held.revision());
            named = branches;
        }
        let lacking = self.look_again_at_lacking(named).await;
        BranchRound {
            list,
            catalog: self.cursor,
            lacking,
        }
    }

    /// Look at every branch in the next round that this node may hold while `named` is the
    /// lifecycle it holds, and that it does not hold at the newest checkpoint the owner catalogued.
    /// Returns how many there are.
    async fn look_again_at_lacking(&mut self, named: &NamedBranches) -> usize {
        let mut lacking = 0_usize;
        let mut visited = nervix_execution::CooperativeUnits::new();
        for (branch, catalogued) in &self.owner {
            visited.item().await;
            if !Self::may_install(named, branch.as_ref()) {
                continue;
            }
            if let Some(known) = self.held.get(branch)
                && known.state == catalogued.newest.state
                && known.held.covers(catalogued.newest.revision)
            {
                continue;
            }
            lacking = lacking
                .checked_add(1)
                .assured("it counts the entries of a map in memory");
            if !self.pending.contains_key(branch) {
                self.pending
                    .insert(branch.clone(), PendingBranch::default());
            }
        }
        lacking
    }

    /// Whether this node may install a checkpoint of `branch` while `named` is the lifecycle it
    /// holds. A branch has to be named; unparametrized work is never evicted, so its state is
    /// installed whatever the lifecycle names.
    fn may_install(named: &NamedBranches, branch: Option<&BranchKey>) -> bool {
        match branch {
            Some(branch) => named.names(Some(branch)),
            None => true,
        }
    }

    /// The waiting record of `branch`, which waits from now on if it did not already.
    fn waiting(&mut self, branch: Option<BranchKey>) -> &mut PendingBranch {
        if !self.pending.contains_key(&branch) {
            self.pending
                .insert(branch.clone(), PendingBranch::default());
        }
        self.pending
            .get_mut(&branch)
            .verified("the branch was inserted just above when it did not wait yet")
    }
}

#[cfg(test)]
#[path = "replica_branch_checkpoints_tests.rs"]
mod tests;
