//! A unit's following of its parametrizer partition's view on this node.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which installed service of one partition unit a processor or generator unit
//!   follows, and the revision of its view the unit has seen.
//! - **Depends on.** The partition services installed on this node.
//! - **Must not know.** What a unit keeps in its branches' parts, or how the owner decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::ResultExt as _;

use super::*;

/// One unit's following of its partition. It holds no branch: every branch is read from the
/// partition's view, whose entries hold the parts this node runs.
pub(in crate::runtime) struct FollowedPartition {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    unit: Unit,
    followed: Option<FollowedService>,
}

struct FollowedService {
    service: Arc<ParametrizerPartitionService>,
    changes: watch::Receiver<u64>,
}

impl FollowedPartition {
    pub(in crate::runtime) fn new(
        runtime: &Runtime,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
    ) -> Self {
        let mut partition = Self {
            runtime: runtime.clone(),
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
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
        let changes = service.changes();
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

    /// Let a removed branch's entry leave the view once its last part left.
    pub(in crate::runtime) fn release_removed(&self, key: &BranchKey) {
        if let Some(followed) = &self.followed {
            followed.service.release_removed(key);
        }
    }
}
