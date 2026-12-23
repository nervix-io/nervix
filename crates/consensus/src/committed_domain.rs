//! One domain as one committed revision holds it, together with the runs its state belongs to.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading a domain's lifecycle, its Models, where its units run, the history each
//!   unit's state belongs to, the committed run of every member and which of them are recorded lost
//!   from one applied state.
//! - **Depends on.** The records of the domains, of their schedules, of the members and of the
//!   verdicts about them.
//! - **Must not know.** What a reader concludes from two such revisions, or how a server applies
//!   one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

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
    /// The members whose committed run is recorded lost.
    pub lost: BTreeSet<ClusterNodeName>,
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
        let mut lost = BTreeSet::new();
        for (member, _) in self.last_membership.membership().nodes() {
            if let Some(committed) = self.node_records.get(member) {
                runs.insert(member.clone(), committed.record.identity().incarnation());
            }
            // A verdict ends with its run's record, so the one a member has is about that run.
            if self.node_losses.contains_key(member) {
                lost.insert(member.clone());
            }
        }
        Some(CommittedDomain {
            state,
            scheduled: self.schedule.scheduled(domain),
            lineages,
            runs,
            lost,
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

#[cfg(test)]
mod tests {
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{ClusterNodeIdentity, Timestamp};
    use nervix_primitives::sync::Arc;
    use openraft::{BasicNode, StoredMembership};

    use super::*;
    use crate::{
        AppliedEntryContext, ConsensusCommand, ConsensusResponse, LeaderTenure,
        apply_consensus_command_at, tests::running_domain_state,
    };

    const TERM: u64 = 5;

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).expect("the fixture's node names are identifiers")
    }

    fn worker(run: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(node("worker"), ClusterNodeIncarnation::new(run))
    }

    /// The domain `orders` of a cluster whose members `worker` and `joining` committed no record.
    fn state() -> StateMachineData {
        let nodes = BTreeMap::from([
            (node("worker"), BasicNode::new("worker.example:7001")),
            (node("joining"), BasicNode::new("joining.example:7001")),
        ]);
        let membership =
            openraft::Membership::new(vec![[node("worker")].into_iter().collect()], nodes)
                .expect("the fixture's membership has one voter");
        let mut state = StateMachineData {
            last_membership: Arc::new(StoredMembership::new(None, membership)),
            ..StateMachineData::default()
        };
        let orders = running_domain_state("orders");
        state.domains.insert(orders.id.clone(), orders);
        state
    }

    fn apply(state: &mut StateMachineData, command: ConsensusCommand) {
        let context = AppliedEntryContext { leader_term: TERM };
        let applied = apply_consensus_command_at(state, &command, context);
        assert_eq!(applied.response, ConsensusResponse::Applied);
    }

    fn announce(state: &mut StateMachineData, run: ClusterNodeIdentity) {
        let mut record = Arbitrary::new(&[], Domain::Vocabulary).node_record();
        record.claim.identity = run;
        let record = Box::new(record);
        apply(state, ConsensusCommand::AnnounceNodeRecord { record });
    }

    #[test]
    fn a_member_is_lost_from_the_verdict_about_its_run_until_another_run_commits() {
        let mut state = state();
        let orders = running_domain_state("orders").id;
        let read = |state: &StateMachineData| {
            let committed = state
                .committed_domain(&orders)
                .expect("the fixture holds the domain");
            (committed.runs, committed.lost)
        };
        assert_eq!(read(&state), (BTreeMap::new(), BTreeSet::new()));

        announce(&mut state, worker(7));
        let running = |run| BTreeMap::from([(node("worker"), ClusterNodeIncarnation::new(run))]);
        assert_eq!(read(&state), (running(7), BTreeSet::new()));

        apply(
            &mut state,
            ConsensusCommand::RecordNodeLoss {
                run: worker(7),
                since: Timestamp::from_unix_nanos(1_000_000_000),
                tenure: LeaderTenure {
                    leader_id: node("leader"),
                    term: TERM,
                },
            },
        );
        // The run that is lost stays the member's committed run until it commits another.
        assert_eq!(read(&state), (running(7), BTreeSet::from([node("worker")])));

        announce(&mut state, worker(8));
        assert_eq!(read(&state), (running(8), BTreeSet::new()));
        assert!(
            state
                .committed_domain(&running_domain_state("other").id)
                .is_none()
        );
    }
}
