//! `SYNC`: saving a domain's state, and copying it to its replicas, because an operator asks now.
//!
//! Layer: vocabulary.
//! - **Owns.** The safety a `SYNC` asks for, what each partition then needs, and the refusal of a
//!   request the cluster's replica count can never meet.
//! - **Depends on.** Serialization and the canonical spelling of durations.
//! - **Must not know.** How a server saves, copies or flushes a state, or how a session waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns what a SYNC statement asks for")
)]

use std::{num::NonZeroU32, time::Duration};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::CheckpointLineage;

/// `SYNC { DURABLE | IN MEMORY } TO { OWNER | <n> REPLICAS | ALL REPLICAS } [CANCEL AFTER
/// <duration>]`: saves and copies the state of the active domain now, and waits until every
/// partition has reached the level.
///
/// The level has no default: a statement that leaves out either half is not a `SYNC`, so nobody
/// takes a copy in memory for one on disk.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct SyncDomain {
    pub level: SyncLevel,
    /// How long after its request the statement is called off when it still waits. Absent, it
    /// waits without a limit of its own. Nothing of a save can be forced through, so the statement
    /// takes no `ENFORCE AFTER`.
    pub cancel_after: Option<Duration>,
}

/// The safety a `SYNC` asks for: where the state has to be, and on what.
///
/// A copy in the owner's memory alone is where the state already is, so `IN MEMORY TO OWNER` asks
/// for nothing and cannot be written.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum SyncLevel {
    /// `DURABLE TO …`: every copy counted is on its server's disk, where a power failure leaves it.
    Durable(SyncTarget),
    /// `IN MEMORY TO …`: the replicas counted hold the state at least in memory, which survives the
    /// loss of its owner but not of every server at once.
    InMemory(SyncReplicas),
}

/// The copies a `SYNC DURABLE` counts.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum SyncTarget {
    /// `OWNER`: the server that runs the partition.
    Owner,
    /// `… REPLICAS`: the owner and as many of the partition's replicas.
    Replicas(SyncReplicas),
}

/// How many replicas of each partition a `SYNC` waits for.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum SyncReplicas {
    /// `<n> REPLICAS`: at least this many, of whichever servers hold the partition's copies.
    Count(NonZeroU32),
    /// `ALL REPLICAS`: as many as the cluster keeps of every partition, its
    /// `RUNTIME_STATE_REPLICA_COUNT`.
    All,
}

/// What a `SYNC` asks of each partition, once the replica count of the cluster it runs in is known.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum PartitionSyncLevel {
    /// The owner's save, and the copies of at least this many replicas, are on their servers'
    /// disks.
    Durable { replicas: u32 },
    /// At least this many replicas hold their copies of what the owner saved. Nobody waits until
    /// the save or the copies are on a disk.
    InMemory { replicas: NonZeroU32 },
}

/// How the server a `SYNC` asks about a partition owns it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum PartitionOwnership {
    /// One server at a time owns the partition, and the asked one owns it under the history
    /// `lineage`. While that server does not run the partition under it, because it has not taken
    /// the partition over yet or has given it up, the question waits. The asking server reads in
    /// the committed schedule what became of the partition, and withdraws the question then.
    OneServer { lineage: CheckpointLineage },
    /// Every server runs the partition's graph node, and each owns a part of its own. The cluster
    /// commits one history for such a node, that of one of these servers, which says nothing about
    /// the others. So the question names none.
    EveryServer,
}

/// Why the cluster's replica count can never meet a `SYNC`, so the request is refused at once
/// instead of waiting for copies nobody will make.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "holding the replicas a SYNC asks for against those the cluster keeps is a pure \
                  refusal"
    )
)]
pub enum SyncReplicasError {
    #[error(
        "SYNC asks for {asked} replicas of every partition, and the cluster keeps {kept} \
         (RUNTIME_STATE_REPLICA_COUNT)"
    )]
    MoreThanKept { asked: NonZeroU32, kept: u32 },
    #[error(
        "SYNC asks for all replicas, and the cluster keeps none (RUNTIME_STATE_REPLICA_COUNT is 0)"
    )]
    NoneKept,
}

impl SyncReplicas {
    /// How many replicas of each partition have to confirm in a cluster that keeps `kept` of each.
    pub fn asked(self, kept: u32) -> Result<NonZeroU32, SyncReplicasError> {
        match self {
            Self::Count(asked) if asked.get() > kept => {
                Err(SyncReplicasError::MoreThanKept { asked, kept })
            }
            Self::Count(asked) => Ok(asked),
            Self::All => NonZeroU32::new(kept).ok_or(SyncReplicasError::NoneKept),
        }
    }
}

impl SyncLevel {
    /// What the level asks of each partition in a cluster that keeps `kept` replicas of each.
    pub fn of_each_partition(self, kept: u32) -> Result<PartitionSyncLevel, SyncReplicasError> {
        match self {
            Self::Durable(SyncTarget::Owner) => Ok(PartitionSyncLevel::Durable { replicas: 0 }),
            Self::Durable(SyncTarget::Replicas(replicas)) => {
                let replicas = replicas.asked(kept)?.get();
                Ok(PartitionSyncLevel::Durable { replicas })
            }
            Self::InMemory(replicas) => {
                let replicas = replicas.asked(kept)?;
                Ok(PartitionSyncLevel::InMemory { replicas })
            }
        }
    }
}

impl PartitionSyncLevel {
    /// Whether every copy the level counts has to be on its server's disk.
    pub fn is_durable(self) -> bool {
        match self {
            Self::Durable { .. } => true,
            Self::InMemory { .. } => false,
        }
    }

    /// How many replicas of the partition have to confirm: none when the owner alone counts.
    pub fn replicas(self) -> u32 {
        match self {
            Self::Durable { replicas } => replicas,
            Self::InMemory { replicas } => replicas.get(),
        }
    }
}

impl std::fmt::Display for SyncReplicas {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count(count) => write!(f, "{count} REPLICAS"),
            Self::All => f.write_str("ALL REPLICAS"),
        }
    }
}

impl std::fmt::Display for SyncTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owner => f.write_str("OWNER"),
            Self::Replicas(replicas) => replicas.fmt(f),
        }
    }
}

impl std::fmt::Display for SyncLevel {
    /// The level as canonical Plexus writes it, such as `DURABLE TO 1 REPLICAS`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Durable(target) => write!(f, "DURABLE TO {target}"),
            Self::InMemory(replicas) => write!(f, "IN MEMORY TO {replicas}"),
        }
    }
}

impl SyncDomain {
    /// The statement as canonical Plexus writes it.
    pub(crate) fn to_canonical_plexus(self) -> String {
        match self.cancel_after {
            None => format!("SYNC {};", self.level),
            Some(after) => {
                let limit = crate::WaitLimit::Cancel { after };
                format!("SYNC {} {limit};", self.level)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    fn count(count: u32) -> SyncReplicas {
        SyncReplicas::Count(NonZeroU32::new(count).assured("the test counts at least one"))
    }

    #[test]
    fn the_owner_alone_needs_no_replica_whatever_the_cluster_keeps() {
        for kept in [0, 1, 2] {
            let asked = SyncLevel::Durable(SyncTarget::Owner).of_each_partition(kept);
            assert_eq!(asked, Ok(PartitionSyncLevel::Durable { replicas: 0 }));
        }
    }

    #[test]
    fn a_count_is_met_up_to_what_the_cluster_keeps_and_refused_above_it() {
        for level in [
            SyncLevel::Durable(SyncTarget::Replicas(count(2))),
            SyncLevel::InMemory(count(2)),
        ] {
            for kept in [2, 3] {
                let asked = level
                    .of_each_partition(kept)
                    .assured("the cluster keeps at least the two replicas asked for");
                assert_eq!(asked.replicas(), 2);
            }
            let refused = level
                .of_each_partition(1)
                .expect_err("two replicas are more than the one the cluster keeps");
            assert_eq!(
                refused.to_string(),
                "SYNC asks for 2 replicas of every partition, and the cluster keeps 1 \
                 (RUNTIME_STATE_REPLICA_COUNT)"
            );
        }
    }

    #[test]
    fn all_replicas_are_as_many_as_the_cluster_keeps_and_refused_when_it_keeps_none() {
        for level in [
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            SyncLevel::InMemory(SyncReplicas::All),
        ] {
            for kept in [1, 3] {
                let asked = level
                    .of_each_partition(kept)
                    .assured("the cluster keeps at least one replica");
                assert_eq!(asked.replicas(), kept);
            }
            assert_eq!(level.of_each_partition(0), Err(SyncReplicasError::NoneKept));
        }
    }

    #[test]
    fn a_partition_needs_its_copies_on_disk_only_for_a_durable_level() {
        for (level, durable) in [
            (SyncLevel::Durable(SyncTarget::Owner), true),
            (SyncLevel::Durable(SyncTarget::Replicas(count(1))), true),
            (SyncLevel::InMemory(count(1)), false),
        ] {
            let asked = level
                .of_each_partition(1)
                .assured("the cluster keeps the one replica asked for");
            assert_eq!(asked.is_durable(), durable);
        }
    }

    #[test]
    fn canonical_text_spells_every_level_and_the_limit() {
        for (level, cancel_after, expected) in [
            (
                SyncLevel::Durable(SyncTarget::Owner),
                None,
                "SYNC DURABLE TO OWNER;",
            ),
            (
                SyncLevel::Durable(SyncTarget::Replicas(count(1))),
                Some(Duration::from_millis(1500)),
                "SYNC DURABLE TO 1 REPLICAS CANCEL AFTER 1500ms;",
            ),
            (
                SyncLevel::InMemory(SyncReplicas::All),
                Some(Duration::ZERO),
                "SYNC IN MEMORY TO ALL REPLICAS CANCEL AFTER 0s;",
            ),
        ] {
            let statement = SyncDomain {
                level,
                cancel_after,
            };
            assert_eq!(statement.to_canonical_plexus(), expected);
        }
    }
}
