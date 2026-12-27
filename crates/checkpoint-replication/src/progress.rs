//! What the replicas of one placement reported holding.

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::ClusterNodeName;

#[cfg(kani)]
mod kani_proofs;

/// The highest revision each replica of one placement reported holding on its stable storage.
///
/// A replica's progress only rises. Acknowledgements travel independently of each other, and a
/// replica acknowledges what it already holds again whenever it is offered a checkpoint, so an
/// older report can arrive after a newer one; it leaves the newer one in place.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicaProgress {
    held: BTreeMap<ClusterNodeName, u64>,
}

impl ReplicaProgress {
    /// Record that `replica` reported holding `revision`, and whether that raised what it holds.
    pub fn record(&mut self, replica: &ClusterNodeName, revision: u64) -> bool {
        self.held.record(replica, revision)
    }

    /// The highest revision `replica` reported holding, or nothing when it never reported.
    pub fn held(&self, replica: &ClusterNodeName) -> Option<u64> {
        self.held.held(replica)
    }

    /// Whether `replica` reported holding `revision` or a newer one.
    pub fn holds(&self, replica: &ClusterNodeName, revision: u64) -> bool {
        self.held.holds(replica, revision)
    }

    /// The replicas among `replicas` that have not reported holding `revision`.
    pub fn awaiting(
        &self,
        replicas: &BTreeSet<ClusterNodeName>,
        revision: u64,
    ) -> BTreeSet<ClusterNodeName> {
        let mut awaiting = BTreeSet::new();
        self.held.visit_awaiting(replicas, revision, |replica| {
            awaiting.insert(replica.clone());
        });
        awaiting
    }

    /// How many of `replicas` reported holding `revision`.
    pub fn holding(&self, replicas: &BTreeSet<ClusterNodeName>, revision: u64) -> usize {
        self.held.holding(replicas, revision)
    }
}

// Each storage operation addresses one replica's entry. The production ledger uses a BTreeMap,
// and the bounded proof uses one slot per identity to model those same operations.
trait RevisionLedger {
    type Replica;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each announcement step or look at the replicas reads one replica's revision \
                      in the caller-owned ledger"
        )
    )]
    fn held(&self, replica: &Self::Replica) -> Option<u64>;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each replica report looks up its revision in the caller-owned ledger"
        )
    )]
    fn held_mut(&mut self, replica: &Self::Replica) -> Option<&mut u64>;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each first replica report inserts its revision into the caller-owned ledger"
        )
    )]
    fn insert_report(&mut self, replica: &Self::Replica, revision: u64);

    fn record(&mut self, replica: &Self::Replica, revision: u64) -> bool {
        let Some(held) = self.held_mut(replica) else {
            self.insert_report(replica, revision);
            return true;
        };
        if *held >= revision {
            return false;
        }
        *held = revision;
        true
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each announcement step compares what a replica reported with its revision"
        )
    )]
    fn holds(&self, replica: &Self::Replica, revision: u64) -> bool {
        self.held(replica).is_some_and(|held| held >= revision)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the replicas and one synchronous \
                                   visitor; their effects belong to that caller")
    )]
    fn visit_awaiting<'a>(
        &self,
        replicas: impl IntoIterator<Item = &'a Self::Replica>,
        revision: u64,
        mut visit: impl FnMut(&Self::Replica),
    ) where
        Self::Replica: 'a,
    {
        for replica in replicas {
            if !self.holds(replica, revision) {
                visit(replica);
            }
        }
    }

    fn holding<'a>(
        &self,
        replicas: impl IntoIterator<Item = &'a Self::Replica>,
        revision: u64,
    ) -> usize
    where
        Self::Replica: 'a,
    {
        let mut holding = 0_usize;
        for replica in replicas {
            if self.holds(replica, revision) {
                holding = holding
                    .checked_add(1)
                    .assured("the count rises once per member of a set whose length is a usize");
            }
        }
        holding
    }
}

impl RevisionLedger for BTreeMap<ClusterNodeName, u64> {
    type Replica = ClusterNodeName;

    fn held(&self, replica: &ClusterNodeName) -> Option<u64> {
        self.get(replica).copied()
    }

    fn held_mut(&mut self, replica: &ClusterNodeName) -> Option<&mut u64> {
        self.get_mut(replica)
    }

    fn insert_report(&mut self, replica: &ClusterNodeName, revision: u64) {
        self.insert(replica.clone(), revision);
    }
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
