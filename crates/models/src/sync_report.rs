//! What a `SYNC` answers: how the saving and copying of each partition ended.
//!
//! Layer: vocabulary.
//! - **Owns.** How a `SYNC` ended, which partitions it covered and how each ended with it, what an
//!   unfinished partition waited for, why one failed, and which states of the domain have no saved
//!   form.
//! - **Depends on.** The level a `SYNC` asks for, node, unit and cluster node names, the states a
//!   graph node keeps, and serialization.
//! - **Must not know.** How a partition is saved or copied, how the statement waits, or how a
//!   client receives the report.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns what a SYNC statement answers")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::{
    ClusterNodeName, DomainName, NodeRef, NodeUnitRef, OwnershipStateComponent, SyncLevel,
};

/// How a `SYNC` of a domain ended, one entry for every partition whose state is saved, and what
/// the domain keeps that no save covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    pub domain: DomainName,
    pub level: SyncLevel,
    pub ending: SyncEnding,
    /// Every partition the statement covered, once each, however often one moved meanwhile. A
    /// graph node dropped while the statement ran has none.
    pub partitions: BTreeMap<SyncedPartition, PartitionSync>,
    /// The states graph nodes keep that have no saved form, so neither this statement nor the
    /// regular schedule saves them. A graph node all of whose states are saved has no entry.
    pub unsaved: BTreeMap<NodeRef, BTreeSet<OwnershipStateComponent>>,
}

/// One partition a `SYNC` covered: a unit of a graph node, on the server that ran it.
///
/// One server runs a unit, so a unit is one partition, whichever servers it moved between. The
/// exception is a graph node that runs on every server, such as an HTTP endpoint's ingestor: each
/// server keeps a state of its own for it that no other server copies, so the unit is a partition
/// on each of them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SyncedPartition {
    pub unit: NodeUnitRef,
    /// The server that ran the partition last, its new one after a move and the lost one after a
    /// loss, or nothing while no server ran it.
    pub owner: Option<ClusterNodeName>,
}

/// How a `SYNC` ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncEnding {
    /// Every partition reached the level.
    Reached,
    /// The statement was called off while partitions still waited.
    Cancelled(SyncCancellation),
    /// A partition can no longer reach the level for what the domain held when it was asked, so
    /// the statement ended without waiting for the others.
    Failed,
}

/// Why a `SYNC` was called off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncCancellation {
    /// `CANCEL '<id>'` from any session, or the interruption of the one that waited.
    Requested,
    /// The statement's own `CANCEL AFTER` passed.
    Limit { after: Duration },
    /// The domain began to stop, which never waits for a `SYNC`.
    DomainStopped,
    /// The server that ran the statement no longer leads the cluster. Nothing of a `SYNC` is
    /// stored, so the new leader does not go on with it.
    LeadershipLost,
}

/// How one partition ended with its `SYNC`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionSync {
    /// How many replicas confirmed the partition's whole state at the level.
    pub confirmed: u32,
    /// How many replicas had to confirm it: as many as the level asks for, and none for a graph
    /// node that runs on every server, whose state no replica copies.
    pub asked: u32,
    pub outcome: PartitionSyncOutcome,
}

/// Whether one partition reached the level, and why not.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum PartitionSyncOutcome {
    /// Everything the partition held at the request is where the level asks for it.
    Reached,
    /// The statement ended while the partition still waited.
    Cancelled { waiting_for: SyncWait },
    /// The partition can no longer reach the level for what it held at the request.
    Failed { reason: SyncFailure },
}

/// What a partition of a running `SYNC` waits for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum SyncWait {
    /// No server runs the partition.
    NoOwner,
    /// The server that runs the partition has not begun to save it: it takes the partition over,
    /// starts it, hands it to another server, is being replaced by one, or cannot be reached.
    Owner,
    /// The owner saves these states.
    Save {
        states: BTreeSet<OwnershipStateComponent>,
    },
    /// The owner has no memory or no free worker to save these states with until other work
    /// returns some.
    Capacity {
        states: BTreeSet<OwnershipStateComponent>,
    },
    /// Fewer servers keep a copy of the partition than the level asks for, because the cluster has
    /// too few.
    Servers { assigned: u32 },
    /// These servers keep a copy of the partition and have not confirmed it yet.
    Replicas { nodes: BTreeSet<ClusterNodeName> },
}

/// Why a partition can no longer reach the level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SyncFailure {
    /// The server that ran the partition was lost. The copy that took its place may lack what
    /// changed before the request.
    OwnerLost,
    /// The server that runs the partition could not save its state.
    SaveFailed,
}

impl SyncEnding {
    /// Whether every partition reached the level.
    pub fn is_reached(self) -> bool {
        match self {
            Self::Reached => true,
            Self::Cancelled(_) | Self::Failed => false,
        }
    }
}

/// How many partitions of a [`SyncReport`] ended in each way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncCounts {
    pub reached: usize,
    pub cancelled: usize,
    pub failed: usize,
}

impl SyncReport {
    /// How many partitions reached the level, were still waiting, and failed.
    pub fn counts(&self) -> SyncCounts {
        let mut counts = SyncCounts::default();
        for partition in self.partitions.values() {
            // A report holds every partition in memory, so no count of them can overflow.
            match partition.outcome {
                PartitionSyncOutcome::Reached => counts.reached += 1,
                PartitionSyncOutcome::Cancelled { .. } => counts.cancelled += 1,
                PartitionSyncOutcome::Failed { .. } => counts.failed += 1,
            }
        }
        counts
    }
}

/// The names of `states` in component order, as a report writes them.
fn state_names(states: &BTreeSet<OwnershipStateComponent>) -> String {
    let names: Vec<&str> = states.iter().map(AsRef::as_ref).collect();
    names.join(", ")
}

impl std::fmt::Display for SyncCancellation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Requested => f.write_str("it was cancelled"),
            Self::Limit { after } => {
                let limit = crate::WaitLimit::Cancel { after: *after };
                write!(f, "its {limit} passed")
            }
            Self::DomainStopped => f.write_str("the domain stops"),
            Self::LeadershipLost => {
                f.write_str("the server that ran it no longer leads the cluster")
            }
        }
    }
}

impl std::fmt::Display for SyncWait {
    /// What the partition waits for, as `SHOW OPERATIONS` and the report name it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoOwner => f.write_str("a server to run it"),
            Self::Owner => f.write_str("its owner to begin"),
            Self::Save { states } => write!(f, "its owner to save {}", state_names(states)),
            Self::Capacity { states } => {
                write!(f, "capacity on its owner to save {}", state_names(states))
            }
            Self::Servers { assigned } => {
                write!(f, "more servers to keep copies ({assigned} assigned)")
            }
            Self::Replicas { nodes } => {
                let names: Vec<&str> = nodes.iter().map(ClusterNodeName::as_str).collect();
                write!(f, "replicas on {}", names.join(", "))
            }
        }
    }
}

impl std::fmt::Display for SyncFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OwnerLost => f.write_str("its owner was lost"),
            Self::SaveFailed => f.write_str("its owner could not save it"),
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;
    use crate::{ModelKind, ModelName, SyncTarget, Unit};

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test node names satisfy the grammar")
    }

    fn partition(index: u32, outcome: PartitionSyncOutcome) -> (SyncedPartition, PartitionSync) {
        let entity = NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("ledger").assured("the test name satisfies the grammar"),
        );
        let partition = SyncedPartition {
            unit: NodeUnitRef::new(entity, Unit::partition(index)),
            owner: Some(node("node-1")),
        };
        let sync = PartitionSync {
            confirmed: 0,
            asked: 1,
            outcome,
        };
        (partition, sync)
    }

    #[test]
    fn a_report_counts_each_partition_under_its_own_outcome() {
        let waiting_for = SyncWait::Servers { assigned: 0 };
        let report = SyncReport {
            domain: DomainName::parse("shop").assured("the test domain satisfies the grammar"),
            level: SyncLevel::Durable(SyncTarget::Owner),
            ending: SyncEnding::Failed,
            partitions: BTreeMap::from([
                partition(0, PartitionSyncOutcome::Reached),
                partition(1, PartitionSyncOutcome::Reached),
                partition(2, PartitionSyncOutcome::Cancelled { waiting_for }),
                partition(
                    3,
                    PartitionSyncOutcome::Failed {
                        reason: SyncFailure::OwnerLost,
                    },
                ),
            ]),
            unsaved: BTreeMap::new(),
        };
        assert_eq!(
            report.counts(),
            SyncCounts {
                reached: 2,
                cancelled: 1,
                failed: 1,
            }
        );
        assert!(!report.ending.is_reached());
    }

    #[test]
    fn every_wait_reads_as_what_the_partition_waits_for() {
        let states = BTreeSet::from([
            OwnershipStateComponent::Deduplicator,
            OwnershipStateComponent::BranchLifecycle,
        ]);
        for (wait, expected) in [
            (SyncWait::NoOwner, "a server to run it"),
            (SyncWait::Owner, "its owner to begin"),
            (
                SyncWait::Save {
                    states: states.clone(),
                },
                "its owner to save branch_lifecycle, deduplicator",
            ),
            (
                SyncWait::Capacity { states },
                "capacity on its owner to save branch_lifecycle, deduplicator",
            ),
            (
                SyncWait::Servers { assigned: 1 },
                "more servers to keep copies (1 assigned)",
            ),
            (
                SyncWait::Replicas {
                    nodes: BTreeSet::from([node("node-3"), node("node-2")]),
                },
                "replicas on node-2, node-3",
            ),
        ] {
            assert_eq!(wait.to_string(), expected);
        }
    }

    #[test]
    fn a_cancellation_names_who_called_the_statement_off() {
        for (cancellation, expected) in [
            (SyncCancellation::Requested, "it was cancelled"),
            (
                SyncCancellation::Limit {
                    after: Duration::from_secs(30),
                },
                "its CANCEL AFTER 30s passed",
            ),
            (SyncCancellation::DomainStopped, "the domain stops"),
            (
                SyncCancellation::LeadershipLost,
                "the server that ran it no longer leads the cluster",
            ),
        ] {
            assert_eq!(cancellation.to_string(), expected);
        }
    }
}
