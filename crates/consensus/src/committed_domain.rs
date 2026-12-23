//! One domain as one committed revision holds it, together with the runs its state belongs to.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading a domain's lifecycle, its Models, where its units run, the history each
//!   unit's state belongs to and the committed run of every member from one applied state.
//! - **Depends on.** The records of the domains, of their schedules and of the members.
//! - **Must not know.** What a reader concludes from two such revisions, or how a server applies
//!   one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_models::{
    CheckpointLineage, ClusterNodeIncarnation, ClusterNodeName, DomainName, DomainState,
    NodeUnitRef, ScheduledDomain,
};

use crate::{Observer, StateMachineData};

/// One domain as one committed revision holds it.
#[derive(Debug, Clone)]
pub struct CommittedDomain {
    pub state: DomainState,
    /// The domain's Models and where its units run, absent for a domain that has no Models.
    pub scheduled: Option<ScheduledDomain>,
    /// The history the state of each unit belongs to. A unit without an owner that committed a
    /// record has none.
    pub lineages: BTreeMap<NodeUnitRef, CheckpointLineage>,
    /// The run of every member that committed a record.
    pub runs: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
}

impl StateMachineData {
    fn committed_domain(&self, domain: &DomainName) -> Option<CommittedDomain> {
        let state = self.domains.get(domain)?.clone();
        let mut lineages = BTreeMap::new();
        for (unit, record) in self.schedule.units(domain) {
            if let Some(lineage) = self.checkpoint_lineage(record) {
                lineages.insert(unit.clone(), lineage);
            }
        }
        let mut runs = BTreeMap::new();
        for (member, _) in self.last_membership.membership().nodes() {
            if let Some(committed) = self.node_records.get(member) {
                runs.insert(member.clone(), committed.record.identity().incarnation());
            }
        }
        Some(CommittedDomain {
            state,
            scheduled: self.schedule.scheduled(domain),
            lineages,
            runs,
        })
    }
}

impl Observer {
    /// `domain` as the newest revision this node applied holds it, absent for a domain that does
    /// not exist. All of it is read from that one revision.
    ///
    /// Whoever follows the domain subscribes with [`Self::subscribe_domains`],
    /// [`Self::subscribe_schedule`] and [`Self::subscribe_placement_inputs`] before it reads: they
    /// announce every write of what this returns.
    pub fn committed_domain(&self, domain: &DomainName) -> Option<CommittedDomain> {
        self.inner.store.inner.state().committed_domain(domain)
    }
}
