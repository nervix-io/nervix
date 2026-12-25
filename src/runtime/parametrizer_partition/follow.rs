//! A unit's following of its parametrizer partition's view on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which installed service of one partition unit a unit follows, which of its
//!   announcements wake the unit, and the revision of its view the unit has seen.
//! - **Depends on.** The partition services installed on this node.
//! - **Must not know.** What a unit keeps in its branches' parts, or how the owner decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::ResultExt as _;

use super::*;

/// Which announcements of its partition wake a follower.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FollowedNews {
    /// Every decision, a creation included.
    Decisions,
    /// Only what can end a branch.
    Endings,
}

impl FollowedNews {
    fn of(self, service: &ParametrizerPartitionService) -> watch::Receiver<u64> {
        match self {
            Self::Decisions => service.changes(),
            Self::Endings => service.endings(),
        }
    }
}

/// One unit's following of its partition. It holds no branch: every branch is read from the
/// partition's view, whose entries hold the parts this node runs.
pub(in crate::runtime) struct FollowedPartition {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    unit: Unit,
    news: FollowedNews,
    followed: Option<FollowedService>,
}

struct FollowedService {
    service: Arc<ParametrizerPartitionService>,
    changes: watch::Receiver<u64>,
}

impl FollowedPartition {
    /// Follow every decision of the partition.
    pub(in crate::runtime) fn new(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Self {
        Self::following(runtime, domain, parametrizer, unit, FollowedNews::Decisions)
    }

    fn following(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        news: FollowedNews,
    ) -> Self {
        let mut partition = Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            news,
            followed: None,
        };
        partition.follow_installed();
        partition
    }

    /// Follow the installed service once the followed one was replaced. A service that left this
    /// node without a successor stays followed: its view still holds the parts the unit has yet
    /// to flush or stop.
    fn follow_installed(&mut self) {
        if let Some(followed) = &self.followed
            && !followed.service.is_superseded()
        {
            return;
        }
        let Some(service) =
            self.runtime
                .installed_branch_partition(&self.domain, &self.parametrizer, self.unit)
        else {
            return;
        };
        let changes = self.news.of(&service);
        self.followed = Some(FollowedService { service, changes });
    }

    /// The partition's current view on this node, or nothing while no service was installed yet.
    /// The revision counts as seen before the view is read, so a later change wakes
    /// [`Self::changed`].
    pub(in crate::runtime) fn view(&mut self) -> Option<StdArc<BranchTableView>> {
        self.follow_installed();
        let followed = self.followed.as_mut()?;
        followed.changes.borrow_and_update();
        Some(followed.service.view.load_full())
    }

    /// The partition's current view on this node, without counting its revision as seen: a read
    /// between two passes must not swallow the change the next pass follows.
    pub(in crate::runtime) fn current(&self) -> Option<StdArc<BranchTableView>> {
        Some(self.service()?.view.load_full())
    }

    /// The service this unit reads now: the followed one, or its successor once it was replaced.
    fn service(&self) -> Option<Arc<ParametrizerPartitionService>> {
        let followed = self.followed.as_ref().map(|followed| &followed.service);
        if let Some(service) = followed
            && !service.is_superseded()
        {
            return Some(service.clone());
        }
        self.runtime
            .installed_branch_partition(&self.domain, &self.parametrizer, self.unit)
            .or_else(|| followed.cloned())
    }

    /// The container of `key`'s branch in the lifetime `incarnation`. A lifetime the view does not
    /// name enters it without a decision, since only the owner decides that a branch exists.
    pub(in crate::runtime) fn hold(
        &self,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchParts> {
        Some(self.service()?.hold(key, incarnation))
    }

    /// Wait until the followed view changed, or its service was replaced, since [`Self::view`]
    /// last read it.
    pub(in crate::runtime) async fn changed(&mut self) {
        match self.followed.as_mut() {
            Some(followed) => followed
                .changes
                .changed()
                .await
                .assured("the followed service holds the sender of its own changes"),
            None => std::future::pending().await,
        }
    }

    /// Let what is left of `key`'s ended lifetimes go: the containers of its earlier ones, and a
    /// removed branch's entry in the view once its last part left.
    pub(in crate::runtime) fn release_removed(&self, key: &BranchKey) {
        if let Some(service) = self.service() {
            service.release_removed(key);
        }
    }
}

/// What a unit's partition ends, for a unit that keeps its branches outside the partition's view.
/// Such a unit visits every branch it holds once one may have ended, so a creation does not wake
/// it.
pub(in crate::runtime) struct FollowedEndings {
    /// Absent for a unit without a parametrizer, whose one branch no partition ends.
    partition: Option<FollowedPartition>,
}

impl FollowedEndings {
    pub(in crate::runtime) fn new(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: Option<&ParametrizerName>,
        unit: Unit,
    ) -> Self {
        let partition = parametrizer.map(|parametrizer| {
            FollowedPartition::following(runtime, domain, parametrizer, unit, FollowedNews::Endings)
        });
        Self { partition }
    }

    /// Wait until the partition may have ended a branch, since this unit began to follow it or
    /// since the last wait. The unit follows the service installed by then, so its look at the
    /// branches afterwards misses nothing that a later wait would not announce.
    pub(in crate::runtime) async fn changed(&mut self) {
        let Some(partition) = self.partition.as_mut() else {
            return std::future::pending().await;
        };
        partition.changed().await;
        partition.follow_installed();
    }
}

#[cfg(test)]
#[path = "follow_tests.rs"]
mod tests;
