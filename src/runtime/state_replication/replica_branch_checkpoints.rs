//! Layer: data plane.
//! Owns: what the replica task of one branch-keyed entity knows of the branch checkpoints it keeps
//! current: the owner's catalog as far as the task read it, what this node holds of each branch,
//! and the branches the task still has to fetch or acknowledge.
//! May depend on: catalog pages, the owner's announcements, the branches a lifecycle names, and
//! typed branch keys.
//! Must not know: how a page, an announcement or a checkpoint travels, how a checkpoint is
//! installed or stored, schedules, or Plexus.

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
    /// Every branch the owner's catalog lists, as far as the task read it, and every other branch
    /// the task knows this node to hold something of.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    known: HashMap<Option<BranchKey>, KnownBranch>,
    /// The branches to look at in the next round, and why.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pending: HashMap<Option<BranchKey>, PendingBranch>,
}

/// What the task knows of one branch.
///
/// Revisions order the checkpoints of one state only. A reset starts a guest over in a state of its
/// own, whose saves are numbered from the start again, so what this node holds of the state before
/// says nothing about them: both facts belong to the one state the record names.
#[derive(Debug, Clone, Copy)]
struct KnownBranch {
    state: RuntimeState,
    /// The newest revision of the state the owner catalogued, absent while the catalog does not
    /// list the branch.
    catalogued: Option<CheckpointRevision>,
    /// What this node holds of the state, absent until the task looked at it: a step reads this
    /// node's own copy first.
    held: Option<Held>,
}

/// One checkpoint of a branch that the owner has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OwnerCheckpoint {
    state: RuntimeState,
    revision: CheckpointRevision,
}

/// What this node holds of one branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Held {
    /// This node holds no checkpoint of the branch.
    Nothing,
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
    /// What this node holds of the branch, when the task already knows. An unknown branch is read
    /// from this node's own copy first.
    pub(super) held: Option<Held>,
    /// The newest revision the owner catalogued or announced for the branch.
    pub(super) target: CheckpointRevision,
    /// Whether the owner announced `target` and waits for this node to acknowledge it, which this
    /// node does even when it already holds it.
    pub(super) acknowledge: bool,
}

/// What happened to one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepOutcome {
    /// The step completed, and this node holds this of the branch afterwards.
    Settled(Held),
    /// The state the step names is not the one this node's schedule names for the branch, such as
    /// guest state of a replaced generation. The step is dropped: a checkpoint of the state the
    /// schedule names brings the branch back when the owner catalogues or announces it.
    Stale,
    /// The step failed before it completed. The branch is looked at again in the next round, with
    /// what this node was found to hold, when the step got that far.
    Failed(Option<Held>),
}

impl Held {
    /// The revision a request for a newer checkpoint names, nothing when this node holds none.
    pub(super) fn after_revision(self) -> Option<CheckpointRevision> {
        match self {
            Self::Nothing => None,
            Self::Revision(revision) => Some(revision),
        }
    }

    /// Whether this is `revision` or a newer checkpoint.
    pub(super) fn covers(self, revision: CheckpointRevision) -> bool {
        match self {
            Self::Nothing => false,
            Self::Revision(held) => held >= revision,
        }
    }
}

impl KnownBranch {
    /// The newest checkpoint the owner catalogued for the branch.
    fn newest(self) -> Option<OwnerCheckpoint> {
        let revision = self.catalogued?;
        Some(OwnerCheckpoint {
            state: self.state,
            revision,
        })
    }

    /// Whether the record says anything about the branch.
    fn says_something(self) -> bool {
        self.catalogued.is_some() || self.held.is_some()
    }
}

impl ReplicaBranchCheckpoints {
    /// Where the task stands in the owner's catalog.
    pub(super) fn cursor(&self) -> Option<BranchCheckpointCursor> {
        self.cursor
    }

    /// Forget what the task read of the owner's catalog, because the owner holds no branch state
    /// of the entity any more.
    pub(super) fn forget_owner(&mut self) {
        self.cursor = None;
        self.forget_catalog();
    }

    /// Forget every branch the owner catalogued, and keep what this node holds of them.
    fn forget_catalog(&mut self) {
        self.known.retain(|_, known| {
            known.catalogued = None;
            known.says_something()
        });
    }

    /// Apply one page of the owner's catalog, and look at every branch it revised. Returns whether
    /// further changes follow the page.
    pub(super) fn apply(&mut self, listing: CheckpointListing) -> bool {
        let page = match listing {
            CheckpointListing::Restarted(page) => {
                self.forget_catalog();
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
            let Some(known) = self.known.get_mut(&branch) else {
                continue;
            };
            known.catalogued = None;
            if !known.says_something() {
                self.known.remove(&branch);
            }
        }
        for CatalogedCheckpoint {
            branch,
            state,
            lineage,
            lsm,
        } in revised
        {
            let revision = CheckpointRevision::new(lineage, lsm);
            match self.known.get_mut(&branch) {
                Some(known) if known.state == state => known.catalogued = Some(revision),
                // The task has not looked at what this node holds of this state yet.
                _ => {
                    let started = KnownBranch {
                        state,
                        catalogued: Some(revision),
                        held: None,
                    };
                    self.known.insert(branch.clone(), started);
                }
            }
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
        for (branch, known) in &mut self.known {
            if !Self::may_install(current, branch.as_ref()) {
                known.held = None;
                continue;
            }
            let named_before = match previous {
                Some(previous) => Self::may_install(previous, branch.as_ref()),
                None => false,
            };
            if known.catalogued.is_some() && !named_before && !self.pending.contains_key(branch) {
                self.pending
                    .insert(branch.clone(), PendingBranch::default());
            }
        }
        self.known.retain(|_, known| known.says_something());
    }

    /// The steps of the next round: one for every waiting branch this node may install a
    /// checkpoint of while `named` is the lifecycle it holds, and that it may not hold at its newest
    /// known revision yet, or whose announcement it has to acknowledge. A waiting branch
    /// the lifecycle does not name is dropped: a checkpoint of it would be refused, and the
    /// lifecycle that names it brings it back.
    pub(super) fn plan(&mut self, named: &NamedBranches) -> Vec<BranchStep> {
        let mut steps = Vec::new();
        for (branch, pending) in self.pending.drain() {
            if !Self::may_install(named, branch.as_ref()) {
                continue;
            }
            let known = self.known.get(&branch).copied();
            let catalogued = match known {
                Some(known) => known.newest(),
                None => None,
            };
            // An announcement of another state, such as guest state of a generation the catalog has
            // since replaced, never hides the catalogued checkpoint: the catalog lists a checkpoint
            // once, while the owner repeats an announcement until it is acknowledged.
            let newest = match (catalogued, pending.announced) {
                (Some(catalogued), Some(announced))
                    if announced.state == catalogued.state
                        && announced.revision > catalogued.revision =>
                {
                    announced
                }
                (Some(catalogued), _) => catalogued,
                (None, Some(announced)) => announced,
                (None, None) => continue,
            };
            let held = match known {
                Some(known) if known.state == newest.state => known.held,
                _ => None,
            };
            let acknowledge = pending.announced.is_some();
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
        steps
    }

    /// Record what happened to `step`. A failed step is looked at again in the next round.
    pub(super) fn settle(&mut self, step: BranchStep, outcome: StepOutcome) {
        let (held, failed) = match outcome {
            StepOutcome::Settled(held) => (Some(held), false),
            StepOutcome::Stale => (None, false),
            StepOutcome::Failed(held) => (held, true),
        };
        if let Some(held) = held {
            self.record_held(&step, held);
        }
        if !failed {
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

    /// Record that this node holds `held` of the state `step` names.
    fn record_held(&mut self, step: &BranchStep, held: Held) {
        match self.known.get_mut(&step.branch) {
            Some(known) if known.state == step.state => known.held = Some(held),
            // The record keeps to the state the owner's catalog lists.
            Some(known) if known.catalogued.is_some() => {}
            _ => {
                let unlisted = KnownBranch {
                    state: step.state,
                    catalogued: None,
                    held: Some(held),
                };
                self.known.insert(step.branch.clone(), unlisted);
            }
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
        for (branch, known) in &self.known {
            visited.item().await;
            let Some(catalogued) = known.catalogued else {
                continue;
            };
            if !Self::may_install(named, branch.as_ref()) {
                continue;
            }
            if let Some(held) = known.held
                && held.covers(catalogued)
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
