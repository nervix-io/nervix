//! Which of the keys in a unit's stored lifecycle the unit can have claimed.
//!
//! While a partition count changes, a unit claims every key the count moved to it from the unit
//! that held the key until then, and its next stored lifecycle names the key. An older lifecycle
//! can also name such a key, one the unit gave away in an earlier change and gets back in this
//! one. That copy is outdated: the key's newest state lies in the other unit until this unit has
//! claimed it.
//!
//! The unit's own partition tells the two apart. It takes a key's lifetime over, and tells every
//! node that runs its branches, before the unit claims the key: its owner answers neither the unit
//! that has a record of the key nor the holder that is about to offer it before that is done. So
//! the unit cannot have claimed a key whose lifetime its partition got only once the unit read its
//! lifecycle.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table of a unit's own partition as its node held it when the unit began to read
//!   its lifecycle, what that table and the partition's owner say about each key, and when waiting
//!   for the owner's word ends, also as a plan is about to install the partition anew.
//! - **Depends on.** This node's view of the partition and how each branch came into it, the
//!   questions to the partition's owner, cluster membership and the partitions this node installs.
//! - **Must not know.** What a copy holds, how a unit claims a key or how it restores its branches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit in a partition transition asks once, as it restores its branches, which \
                  of them it can have claimed"
    )
)]

use nervix_interconnect::HandoffRelease;

use super::*;

/// Whether a unit can have claimed a key before it read its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum PriorClaim {
    /// It can: its partition had the key's lifetime, or nothing on this node tells.
    Possible,
    /// It cannot: its partition got the key's lifetime later, or does not have it.
    Excluded,
    /// This node may have missed that the partition took the key over. The partition's owner tells.
    Unanswered,
}

/// The table of a unit's own partition, as this node holds it when the unit begins to read its
/// lifecycle.
///
/// The partition can take a key over while the unit reads. A table that is taken only then names
/// the key, as if the unit could have claimed it.
pub(in crate::runtime) struct TableBeforeRead {
    runtime: Runtime,
    service: Arc<ParametrizerPartitionService>,
    table: StdArc<BranchTableView>,
}

/// The table of a unit's own partition for a unit that has read its lifecycle.
pub(in crate::runtime) struct TableAtRead {
    held: TableBeforeRead,
    /// The first question whose answer says what this node had missed of the table by then.
    question: u64,
}

/// What a node can say at one moment about the claims of a unit that read its lifecycle before.
pub(in crate::runtime) struct ClaimEvidence<'a> {
    at_read: &'a BranchTableView,
    since: SinceRead,
}

/// What became of a partition's table after a unit read its lifecycle.
enum SinceRead {
    /// Nothing can have been missing from it: this node decides the partition.
    Complete,
    /// The owner made up for what this node had missed, and this is the table now.
    Confirmed(StdArc<BranchTableView>),
    /// The owner is asked.
    Asked,
    /// Its owner left, or this node goes by another table of the partition or is about to.
    Abandoned,
}

/// The tables of the partitions that a plan is about to install anew on this node.
///
/// The plan first waits for units to hand their branches over, and the owner it replaces may run
/// the partition no longer and never give its word. So nobody waits for the word of such an owner
/// until this is dropped, once the partitions are installed or the plan has failed.
pub(in crate::runtime) struct AbandonedTables {
    services: Vec<Arc<ParametrizerPartitionService>>,
}

impl Drop for AbandonedTables {
    fn drop(&mut self) {
        for service in &self.services {
            service.confirmation.keep();
        }
    }
}

impl ClaimEvidence<'_> {
    /// Whether the unit can have claimed the lifetime `incarnation` of `key` before it read its
    /// lifecycle.
    pub(in crate::runtime) fn prior_claim(&self, key: &BranchKey, incarnation: u64) -> PriorClaim {
        if let Some(entry) = self.at_read.entry(key)
            && entry.incarnation == incarnation
        {
            return PriorClaim::Possible;
        }
        let table = match &self.since {
            SinceRead::Complete => return PriorClaim::Excluded,
            SinceRead::Asked => return PriorClaim::Unanswered,
            // Without its owner's word, a table that lacks the key may only be behind.
            SinceRead::Abandoned => return PriorClaim::Possible,
            SinceRead::Confirmed(table) => table,
        };
        if let Some(entry) = table.entry(key)
            && entry.incarnation == incarnation
            && !entry.witnessed
        {
            // It came with the owner's complete table, which this node needed because it had missed
            // something. That may have been this very lifetime.
            return PriorClaim::Possible;
        }
        // The node saw the lifetime come in, or the partition does not have it.
        PriorClaim::Excluded
    }
}

impl TableBeforeRead {
    /// The unit has read its lifecycle now.
    pub(in crate::runtime) fn lifecycle_read(self) -> TableAtRead {
        TableAtRead {
            question: self.service.confirmation.next_question(),
            held: self,
        }
    }
}

impl TableAtRead {
    /// What this node can say now.
    pub(in crate::runtime) fn evidence(&self) -> ClaimEvidence<'_> {
        let TableBeforeRead {
            runtime,
            service,
            table,
        } = &self.held;
        let since = if service.decides_here {
            SinceRead::Complete
        } else if service.confirmation.is_confirmed(self.question) {
            SinceRead::Confirmed(service.view.load_full())
        } else if runtime.installs(service)
            && !service.confirmation.is_abandoned()
            && runtime.reaches_owner_of(service)
        {
            SinceRead::Asked
        } else {
            SinceRead::Abandoned
        };
        ClaimEvidence {
            at_read: table,
            since,
        }
    }

    /// Resolves once [`Self::evidence`] leaves no key unanswered. Something else asks the owner.
    ///
    /// The owner's word is not worth waiting for once the owner left, or once this node installed
    /// the partition anew or is about to. The plan that does so waits for this unit to hand its
    /// branches over, before it installs the partition or after, and the unit hands none over
    /// before it has restored them.
    pub(in crate::runtime) async fn until_answered(&self) {
        let TableBeforeRead {
            runtime, service, ..
        } = &self.held;
        nervix_primitives::select! {
            biased;
            () = service.confirmation.until_confirmed(self.question) => {}
            () = service.confirmation.until_abandoned() => {}
            () = runtime.until_replaced(service) => {}
            () = runtime.until_owner_left(service) => {}
        }
    }
}

impl Runtime {
    /// The table of the partition whose keys the unit of `transition` claims, for a unit that is
    /// about to read its lifecycle. Nothing when this node knows no table of the partition's owner
    /// yet.
    pub(in crate::runtime) fn table_of_claims(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) -> Option<TableBeforeRead> {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: transition.parametrizer.clone(),
            unit: transition.unit,
            epoch: transition.epoch,
        };
        let service = self.branch_partition_service(&subject).ok()?;
        let table = service.view.load_full();
        if table.owner.as_ref() != Some(&service.scheduled_owner) {
            return None;
        }
        Some(TableBeforeRead {
            runtime: self.clone(),
            service,
            table,
        })
    }

    /// Has nobody wait any more for the word of an owner whose partition this node installs anew
    /// with `revision`, or withdraws.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each swap to a committed schedule compares the installed partitions with it \
                      once"
        )
    )]
    pub(in crate::runtime) fn abandon_tables_replaced_by(
        &self,
        revision: &ExecutionRevision,
    ) -> AbandonedTables {
        let mut services = Vec::new();
        for installed in self.inner.parametrizer_partitions.iter() {
            if installed.key().entity.domain == revision.domain && !installed.goes_on_in(revision) {
                services.push(installed.value().clone());
            }
        }
        for service in &services {
            service.confirmation.abandon();
        }
        AbandonedTables { services }
    }

    /// Whether `service` is the one this node has installed for its partition.
    fn installs(&self, service: &ParametrizerPartitionService) -> bool {
        match self.installed_service_of_epoch(&service.subject) {
            Some(installed) => installed.generation == service.generation,
            None => false,
        }
    }

    fn reaches_owner_of(&self, service: &ParametrizerPartitionService) -> bool {
        match &*self.inner.remote_dispatcher.load() {
            Some(dispatcher) => dispatcher.target_is_live(&service.scheduled_owner),
            None => false,
        }
    }

    /// Resolves once this node installed another service for the partition of `service`, or none.
    async fn until_replaced(&self, service: &ParametrizerPartitionService) {
        // Subscribed before the services are read, so one installed since ends the wait.
        let mut services = self
            .inner
            .handoff_releases
            .subscribe(HandoffRelease::ServicesChanged);
        while self.installs(service) {
            nervix_primitives::task::consume_budget().await;
            services.changed().await;
        }
    }

    /// Resolves once membership lists the owner of `service`'s partition no longer.
    async fn until_owner_left(&self, service: &ParametrizerPartitionService) {
        if let Some(dispatcher) = self.inner.remote_dispatcher.load_full() {
            dispatcher.target_left(&service.scheduled_owner).await;
        }
    }
}

#[cfg(test)]
#[path = "prior_claims_tests.rs"]
mod tests;
