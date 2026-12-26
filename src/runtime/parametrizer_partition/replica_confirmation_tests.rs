//! When a parametrizer partition has the former partition of a key it took over forget the key,
//! while the partition's registry has replicas.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of what each replica of the claiming partition has to confirm before the former
//!   partition of a key is asked to forget it: also for a key a restarted partition finds in a
//!   catalog, and after the schedule named another replica or none. That a record which asks for the
//!   key waits for none of it, and that the forget follows the last confirmation at once.
//! - **Depends on.** The production schedule application, the partition owner services of one node
//!   and the confirmations that node takes from replicas.
//! - **Must not know.** How a replica hears of a registry, fetches or stores it, or how a former
//!   partition stores that it forgot a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{CheckpointRevision, NodeUnitRef, ParametrizerPartitionEpoch, ScheduledDomain};
use nervix_primitives::time::{sleep, timeout};

use super::{
    paused_takeover_tests::SCAN_INTERVAL,
    tests::at,
    transition_tests::{HANG_GUARD, KeyToMove, TestNode, parametrizer_node, scheduled},
    *,
};
use crate::runtime::{
    RuntimeStatePlacement, StateSyncAck,
    test_fixtures::{domain, named},
};

/// The node that keeps a copy of the claiming partition's registry, and the one that takes its place
/// in some tests.
pub(super) const REPLICA: &str = "node-2";
const OTHER_REPLICA: &str = "node-3";

/// How long after a confirmation the former partition may still have the key. It is far shorter than
/// the time between two scans of a partition.
const AT_ONCE: Duration = Duration::from_secs(1);

/// The schedule of `epoch` that has each of `replicas` keep a copy of the registry of each of
/// `partitions`, and of no other partition's.
pub(super) fn scheduled_with_copies(
    epoch: &ParametrizerPartitionEpoch,
    partitions: &[Unit],
    replicas: &[&str],
) -> ScheduledDomain {
    let mut scheduled = scheduled(epoch);
    for partition in partitions {
        let placed = scheduled
            .placement
            .unit_mut(&NodeUnitRef::new(parametrizer_node(), *partition))
            .assured("the parametrizer is scheduled as the partition");
        for replica in replicas {
            placed.assigned_nodes.push(named(replica));
        }
    }
    scheduled
}

impl TestNode {
    /// The placement of the registry of partition `unit`.
    pub(super) fn registry_of(&self, unit: Unit) -> RuntimeStatePlacement {
        self.runtime
            .owner_state_placement_for_unit(
                &domain("default"),
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
                unit,
                None,
            )
            .assured("the applied schedule places the partition's registry")
    }

    /// The revision of the registry of partition `unit` that its replicas were offered last.
    pub(super) fn offered_registry(&self, unit: Unit) -> u64 {
        self.runtime
            .branch_lifecycle(&self.registry_of(unit))
            .assured("this node owns the partition")
            .offered()
            .assured("the partition offered its registry")
            .lsm()
    }

    /// Takes the word of `replica` that it stored revision `lsm` of the registry of partition
    /// `unit`.
    fn replica_stored(&self, replica: &str, unit: Unit, lsm: u64) {
        let placement = self.registry_of(unit);
        let revision = CheckpointRevision::new(placement.checkpoint_lineage.current(), lsm);
        self.runtime.handle_state_replication_ack(
            &named(replica),
            StateSyncAck {
                placement,
                revision,
            },
        );
    }

    /// Takes the word of `replica` that it stored the newest registry partition `unit` offered.
    pub(super) fn replica_stored_registry(&self, replica: &str, unit: Unit) {
        self.replica_stored(replica, unit, self.offered_registry(unit));
    }

    /// The lifetime of the branch of `key` that partition `unit` holds.
    pub(super) async fn lifetime_of(&self, unit: Unit, key: &BranchKey) -> u64 {
        self.owner(unit, |owner| owner.registry.incarnation_of(key))
            .await
            .assured("the partition holds the branch")
    }
}

impl KeyToMove {
    /// Applies a schedule that has each of `replicas` keep a copy of the registry of the key's new
    /// partition, and nobody else.
    pub(super) async fn keep_copies_on(&self, node: &TestNode, replicas: &[&str]) {
        node.apply_and_maintain(&scheduled_with_copies(
            &self.epoch,
            &[self.claimant],
            replicas,
        ))
        .await;
        node.activate().await;
    }

    /// Has a record ask the key's new partition for its branch, which waits for no replica. Returns
    /// the lifetime of the branch.
    pub(super) async fn is_asked_for(&self, node: &TestNode) -> u64 {
        timeout(HANG_GUARD, node.place(&self.key, at(2)))
            .await
            .assured("a record waits for no replica of the partition")
            .assured("the key's new partition takes its branch over")
    }

    /// Checks that the key's former partition keeps it, because of `reason`.
    pub(super) async fn stays(&self, node: &TestNode, reason: &str) {
        assert!(node.holds(self.holder, &self.key).await, "{reason}");
    }
}

/// While only the claiming partition's node has the key's new registry, the loss of that node would
/// begin the key's branch afresh, had the former partition forgotten it. A record of the key goes on
/// at once all the same.
#[nervix_primitives::test]
async fn a_key_stays_in_its_former_partition_until_the_replica_stored_a_registry_that_names_it() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        moving.keep_copies_on(&node, &[REPLICA]).await;
        moving.is_asked_for(&node).await;
        moving
            .stays(&node, "no node but the claimant's has the key yet")
            .await;

        let named_first = node.offered_registry(moving.claimant);
        node.replica_stored(REPLICA, moving.claimant, named_first - 1);
        node.take_keys_over(moving.claimant).await;
        moving
            .stays(&node, "what the replica has is from before the claim")
            .await;

        node.replica_stored(REPLICA, moving.claimant, named_first);
        node.take_keys_over(moving.claimant).await;
        moving.has_moved(&node).await;
    }
}

/// A partition looks at its branches every 30 seconds by default. A key that the replica confirmed
/// between two of these scans waits for no scan, whether a scan or a record had it taken over.
#[nervix_primitives::test(start_paused = true)]
async fn a_key_leaves_its_former_partition_as_soon_as_the_replica_has_it() {
    for demanded in [false, true] {
        let (node, moving) = KeyToMove::start_with_maintenance().await;
        moving.keep_copies_on(&node, &[REPLICA]).await;
        if demanded {
            moving.is_asked_for(&node).await;
        } else {
            sleep(SCAN_INTERVAL + AT_ONCE).await;
        }
        assert!(node.holds(moving.claimant, &moving.key).await);
        moving
            .stays(&node, "no node but the claimant's has the key yet")
            .await;

        node.replica_stored_registry(REPLICA, moving.claimant);
        sleep(AT_ONCE).await;

        moving.has_moved(&node).await;
    }
}

/// The wait follows the schedule. A replica that takes the place of a lost one has to store the
/// registry itself, and what the lost one confirmed counts no more.
#[nervix_primitives::test]
async fn a_replica_in_the_place_of_a_lost_one_has_to_store_the_registry_itself() {
    let (node, moving) = KeyToMove::start().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    moving.is_asked_for(&node).await;

    moving.keep_copies_on(&node, &[OTHER_REPLICA]).await;
    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    moving
        .stays(
            &node,
            "the replica the schedule names now has nothing of the key",
        )
        .await;

    node.replica_stored_registry(OTHER_REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    moving.has_moved(&node).await;
}

/// A schedule that leaves the partition no replica leaves nobody to wait for, and that waits for no
/// scan either.
#[nervix_primitives::test(start_paused = true)]
async fn a_key_leaves_its_former_partition_once_the_schedule_takes_the_last_replica_away() {
    let (node, moving) = KeyToMove::start_with_maintenance().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    moving.is_asked_for(&node).await;
    moving
        .stays(&node, "no node but the claimant's has the key yet")
        .await;

    moving.keep_copies_on(&node, &[]).await;
    sleep(AT_ONCE).await;

    moving.has_moved(&node).await;
}

/// A partition that restarts right after it took a key over learns only from the former partition's
/// catalog that this one still has the key. Its replica may have been as far behind as the former
/// partition then, so the partition waits for it here too.
#[nervix_primitives::test]
async fn a_key_that_only_a_catalog_names_stays_until_the_replica_has_it() {
    let (node, moving) = KeyToMove::start().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    moving.is_taken_over_but_not_forgotten(&node).await;
    node.owner(moving.claimant, |owner| {
        assert!(
            owner.table.owed_forget(&moving.key).is_some(),
            "the new partition took the key over"
        );
        owner.table.owe_forget(&moving.key, None);
    })
    .await;

    node.take_keys_over(moving.claimant).await;
    moving
        .stays(&node, "the replica confirmed nothing since the restart")
        .await;

    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    moving.has_moved(&node).await;
}
