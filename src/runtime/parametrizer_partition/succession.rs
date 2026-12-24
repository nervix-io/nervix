//! Who keeps a parametrizer partition's list of branches next, while this node changes to the
//! schedule that says so.
//!
//! Layer: data plane.
//!
//! - **Owns.** The name of a partition's next owner for as long as this node's swap to that owner's
//!   schedule runs, and what this node decides about a branch while the present owner does not
//!   answer.
//! - **Depends on.** The committed revision, the partition services this node runs, and the tables
//!   of the present and the next owner.
//! - **Must not know.** Which parts a swap stops, what a unit does with the batch it asks for,
//!   Plexus text or placement computation.
//!
//! A swap lets the parts it stops deliver what they hold, and installs the partitions' next
//! services after that. Until then a part asks the owner of the previous schedule. That owner may
//! have left the cluster, which is often why the schedule changed, or it may have made the change
//! already and no longer answer for the partition. A part that waited for its answer would keep the
//! swap from installing the owner that does answer.
//!
//! So a swap names what becomes of each partition before it stops anything. A question the present
//! owner did not answer is then settled by what this node can read:
//!
//! 1. This node's copy of the present owner's table names the branch. The branch lives.
//! 2. Otherwise the next owner's table decides, where that node keeps the partition already.
//! 3. Otherwise this node's complete copy says that the branch ended: an owner tells every node it
//!    reaches of a branch before the branch's first record travels.
//! 4. A node that holds no table and can read none does not know.
//!
//! Without a name the present owner stays, and only it is asked.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// What this node's running swap makes of a partition whose list changes hands.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PartitionSuccession {
    /// The node that keeps the list once the swap installed the partition's next service.
    Owner(ClusterNodeName),
    /// Nobody goes on with the list. The partition ends, or its epoch does, and the owners of the
    /// next epoch keep lists of their own.
    Ends,
}

/// What a node knows about a branch while its partition goes from one owner to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum BranchBetweenOwners {
    /// The branch lives in the partition, in this incarnation.
    Held(u64),
    /// The branch ended, or another partition took it over.
    Ended,
    /// This node holds no table of the present owner, and the next owner keeps none yet.
    Unknown,
}

/// The successions one swap named. They end with it, so that no later failure to reach an owner
/// that stays is taken for its end.
#[must_use = "a partition's next owner has its name only for as long as this lives"]
pub(in crate::runtime) struct NamedPartitionSuccessions {
    services: Vec<Arc<ParametrizerPartitionService>>,
}

impl Drop for NamedPartitionSuccessions {
    fn drop(&mut self) {
        for service in &self.services {
            service.succession.store(None);
        }
    }
}

impl BranchTableView {
    /// The incarnation of `key`'s branch, unless the branch drains: a claimant partition holds it
    /// then.
    fn living_incarnation(&self, key: &BranchKey) -> Option<u64> {
        match self.entry(key) {
            Some(entry) if !entry.draining => Some(entry.incarnation),
            _ => None,
        }
    }
}

impl ParametrizerPartitionService {
    /// What `revision` makes of this partition. Nothing when its owner keeps the list, as
    /// [`Runtime::install_parametrizer_partitions`] keeps its service then.
    fn succession_in(&self, revision: &ExecutionRevision) -> Option<PartitionSuccession> {
        let parametrizer = &self.subject.parametrizer;
        let epoch = match revision.partition_epochs.get(parametrizer) {
            Some(epoch) => epoch.number,
            None => PartitionEpochNumber::FIRST,
        };
        if epoch != self.subject.epoch {
            return Some(PartitionSuccession::Ends);
        }
        let Some(node) = revision.nodes.get(&NodeRef::new(
            ModelKind::Parametrizer,
            ModelName::from(parametrizer),
        )) else {
            return Some(PartitionSuccession::Ends);
        };
        match node.unit_execution_node(self.subject.unit) {
            Some(next) if *next == self.scheduled_owner => None,
            Some(next) => Some(PartitionSuccession::Owner(next.clone())),
            None => Some(PartitionSuccession::Ends),
        }
    }

    /// The incarnation this node's view of the scheduled owner's table holds for `key`, unless the
    /// branch drains there. A view that is not the scheduled owner's is unknown.
    pub(super) fn viewed_incarnation(
        &self,
        key: &BranchKey,
    ) -> error_stack::Result<Option<u64>, BranchOwnershipError> {
        let view = self.view.load();
        if view.owner.as_ref() != Some(&self.scheduled_owner) {
            return Err(Report::new(BranchOwnershipError::Unavailable));
        }
        Ok(view.living_incarnation(key))
    }
}

impl Runtime {
    /// Names what `revision` makes of each partition this node runs of `domain`, for the swap that
    /// is about to change to it. The names end with what this returns.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a swap reads its domain's partition services once, before it stops anything"
        )
    )]
    pub(in crate::runtime) fn name_partition_successions(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) -> NamedPartitionSuccessions {
        let installed = self
            .inner
            .parametrizer_partitions
            .iter()
            .filter(|service| &service.key().entity.domain == domain)
            .map(|service| service.value().clone())
            .collect::<Vec<_>>();
        let mut services = Vec::new();
        for service in installed {
            if let Some(succession) = service.succession_in(revision) {
                service.succession.store(Some(StdArc::new(succession)));
                services.push(service);
            }
        }
        NamedPartitionSuccessions { services }
    }

    /// What this node decides about `key`'s branch after the partition's present owner did not
    /// answer. Nothing where no running swap takes the partition from that owner, which is then the
    /// only one to ask.
    pub(in crate::runtime) async fn branch_between_owners(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
    ) -> Option<BranchBetweenOwners> {
        let subject = self
            .branch_partition_subject(domain, parametrizer, key)
            .ok()?;
        let service = self.branch_partition_service(&subject).ok()?;
        let succession = service.succession.load_full()?;
        let viewed = service.viewed_incarnation(key);
        if let Ok(Some(incarnation)) = viewed {
            return Some(BranchBetweenOwners::Held(incarnation));
        }
        if let PartitionSuccession::Owner(next) = &*succession
            && let Ok(table) = self.fetch_branch_partition_view(&subject, next, None).await
        {
            return Some(match table.living_incarnation(key) {
                Some(incarnation) => BranchBetweenOwners::Held(incarnation),
                None => BranchBetweenOwners::Ended,
            });
        }
        Some(match viewed {
            Ok(_) => BranchBetweenOwners::Ended,
            Err(_) => BranchBetweenOwners::Unknown,
        })
    }

    /// Tells the partition's next owner of activity the present owner did not take, since the next
    /// one goes on with the idle lifetime of `key`'s branch.
    ///
    /// It is told once. An owner that does not keep the partition yet cannot note the activity, and
    /// the branch's idle lifetime then goes on from what the present owner last heard.
    pub(in crate::runtime) async fn tell_next_partition_owner(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        key: &BranchKey,
        incarnation: u64,
        source: BranchActivitySource,
        accepted_at: Timestamp,
    ) {
        let Ok(subject) = self.branch_partition_subject(domain, parametrizer, key) else {
            return;
        };
        let Ok(service) = self.branch_partition_service(&subject) else {
            return;
        };
        let Some(succession) = service.succession.load_full() else {
            return;
        };
        let PartitionSuccession::Owner(next) = &*succession else {
            return;
        };
        let told = self
            .report_activity_to(next, &subject, key, incarnation, source, accepted_at)
            .await;
        if let Err(error) = told {
            tracing::debug!(
                domain = domain.as_str(),
                branch = %BranchScope::from(key),
                next_owner = next.as_str(),
                error = %format_args!("{error:#}"),
                "a partition's next owner did not take the activity of a branch"
            );
        }
    }
}
