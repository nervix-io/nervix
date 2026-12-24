//! Holding back what a restored branch continued with until its partition's list names the branch.
//!
//! A copy of what a branch holds can be older than its partition's list of branches. The list alone
//! says whether the partition still has the branch, and a node recovers the two apart. A branch the
//! partition removed since its copy was taken must end without passing on a row of that copy.
//!
//! Layer: data plane.
//! - **Owns.** Whether a branch may pass on what it holds back, the signal by which its unit tells
//!   it that the list names it, finding the branches of a unit that wait for that signal, and what
//!   the lists this node knows say about one lifetime of a key.
//! - **Depends on.** The unit's branch registry and this node's views of a parametrizer's
//!   partitions.
//! - **Must not know.** What a copy holds, when a processor releases it, or how a partition decides
//!   which branches it has.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{partition_claims::UnitPartitionTransition, *};

/// Tells one branch, once, that its partition's list of branches names it. Its clones share the one
/// answer.
#[derive(Debug, Clone)]
pub(super) struct BranchListing(CancellationToken);

impl BranchListing {
    /// The signal of a branch nobody has found in the list yet.
    fn awaited() -> Self {
        Self(CancellationToken::new())
    }

    /// The list names the branch.
    pub(super) fn confirm(&self) {
        self.0.cancel();
    }

    pub(super) fn is_confirmed(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Waits until the list names the branch.
    pub(super) async fn confirmed(&self) {
        self.0.cancelled().await;
    }
}

/// Whether a branch may pass on what it holds back.
#[derive(Debug, Default)]
pub(super) enum HeldRelease {
    /// Everything leaves when its processor releases it.
    #[default]
    WhenDue,
    /// Nothing leaves before the branch's unit has found the branch in its partition's list,
    /// because the branch continued with what a copy held.
    OnceListed(BranchListing),
}

impl HeldRelease {
    /// Hold everything back until the branch's partition is known to list the branch.
    pub(super) fn await_listing(&mut self) {
        *self = Self::OnceListed(BranchListing::awaited());
    }

    /// The partition lists the branch, so what the branch continued with is its own to pass on.
    pub(super) fn open(&mut self) {
        if let Self::OnceListed(listing) = self {
            listing.confirm();
        }
        *self = Self::WhenDue;
    }

    /// Whether what the branch holds back may leave: the list named the branch, whether or not
    /// the branch has taken up the signal.
    pub(super) fn is_open(&self) -> bool {
        match self {
            Self::WhenDue => true,
            Self::OnceListed(listing) => listing.is_confirmed(),
        }
    }

    /// The signal the branch waits for, while it holds everything back.
    pub(super) fn awaited_listing(&self) -> Option<BranchListing> {
        match self {
            Self::WhenDue => None,
            Self::OnceListed(listing) => Some(listing.clone()),
        }
    }
}

/// A copy a restore continued a branch from. When the partition's list of branches then does not
/// name the branch, the rows of that copy are lost with it.
#[derive(Debug)]
pub(super) enum ContinuedCopy {
    /// A window's running copy, one the branch had published while it kept running. The window goes
    /// on without waiting for the list.
    Window,
    /// The rows a reorderer held, which wait for the list.
    HeldRows(BranchListing),
}

impl ContinuedCopy {
    /// Whether no list is known to have named the branch since its restore.
    pub(super) fn is_unlisted(&self) -> bool {
        match self {
            Self::Window => true,
            Self::HeldRows(listing) => !listing.is_confirmed(),
        }
    }
}

/// What the lists this node knows say about one lifetime of a branch key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ListedLifetime {
    /// A list names it.
    Named,
    /// The list that decides about the key names another lifetime of it, or none.
    Unnamed,
    /// This node does not know that list yet.
    Unknown,
}

/// The parametrizer whose partitions list the branches of one unit, as this node knows them.
pub(super) struct UnitBranchLists<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) domain: &'a DomainName,
    pub(super) parametrizer: &'a ParametrizerName,
    /// The change of partition count the unit takes part in, while one runs.
    pub(super) transition: Option<&'a UnitPartitionTransition>,
}

impl UnitBranchLists<'_> {
    /// Tell each branch of `instances` that waits for its partition's list whether the list names
    /// it, and return whether one still waits: the list that decides about it is not known here
    /// yet, or no longer names it, in which case the unit ends the branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit compares its restored branches with their partition's list when the \
                      list changes, at its maintenance cadence and before it hands them over"
        )
    )]
    pub(super) fn confirm(&self, instances: &ProcessorBranches) -> bool {
        let mut waiting = false;
        for (key, slot) in instances.branches() {
            let Some(branch) = slot.live() else {
                continue;
            };
            let Some(ContinuedCopy::HeldRows(listing)) = &branch.continued_copy else {
                continue;
            };
            if listing.is_confirmed() {
                continue;
            }
            let incarnation = instances
                .incarnation_of(key)
                .verified("the registry holds the key it just listed");
            match self.find(key, incarnation) {
                ListedLifetime::Named => listing.confirm(),
                ListedLifetime::Unnamed | ListedLifetime::Unknown => waiting = true,
            }
        }
        waiting
    }

    /// What the lists say about the lifetime `incarnation` of `key`. Nothing lists the one branch
    /// of unparametrized work, and nothing removes it.
    pub(super) fn find(&self, key: &Option<BranchKey>, incarnation: u64) -> ListedLifetime {
        let Some(branch) = key else {
            return ListedLifetime::Named;
        };
        // While an activation starts this unit, the node still routes by the previous revision. A
        // key of the unit's own partition is compared with the table of the epoch the unit runs in
        // all the same. A draining branch is still its partition's: it keeps its part here until
        // everything it has in motion is finished and the partition removes it.
        let listed = match self.transition {
            Some(transition) if !transition.misplaces(key) => self
                .runtime
                .transition_branch_incarnation(self.domain, transition, branch),
            Some(_) | None => {
                self.runtime
                    .kept_branch_incarnation(self.domain, self.parametrizer, branch)
            }
        };
        let Ok(listed) = listed else {
            return ListedLifetime::Unknown;
        };
        if let Some(listed) = listed {
            return if listed == incarnation {
                ListedLifetime::Named
            } else {
                ListedLifetime::Unnamed
            };
        }
        // The owner can move the lifetime to another partition before that partition's processor
        // claims the state. The lifetime goes on while any published owner view still holds it,
        // that of the partition which gave it away included. An eviction has no such owner.
        let Some(transition) = self.transition else {
            return ListedLifetime::Unnamed;
        };
        if !transition.misplaces(key) {
            return ListedLifetime::Unnamed;
        }
        let held = self.runtime.branch_partition_views_hold_incarnation(
            self.domain,
            self.parametrizer,
            transition,
            branch,
            incarnation,
        );
        match held {
            Some(true) => ListedLifetime::Named,
            Some(false) => ListedLifetime::Unnamed,
            None => ListedLifetime::Unknown,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
