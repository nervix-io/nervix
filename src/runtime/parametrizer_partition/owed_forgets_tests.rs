//! What a parametrizer partition still knows about the keys it took over once it started again or
//! the partition count changed again.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a claim that is not over yet when its partition starts again, with the key
//!   or without it, or when the count changes once more: that each former partition forgets its copy
//!   once the replicas have the key, the oldest copy first, that the branch goes on in its lifetime
//!   and in one partition, and that a branch which went back to a former partition stays there.
//! - **Depends on.** The production schedule application, the partition owner services of one node
//!   and the confirmations that node takes from replicas.
//! - **Must not know.** How a replica stores a registry, how the place of a lost node is taken, or
//!   how a processor or relay unit moves the state of a key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::ParametrizerPartitionEpoch;
use nervix_primitives::time::timeout;

use super::super::{
    replica_confirmation_tests::{REPLICA, scheduled_with_copies},
    tests::at,
    transition_tests::{
        HANG_GUARD, KeyToMove, TestNode, by_tenant, inherited, inherited_tenant, scheduled,
    },
    *,
};
use crate::runtime::test_fixtures::domain;

/// The epoch that begins when the topic of `epoch`'s partitions changes again, to `partitions`
/// partitions, before the change of `epoch` has ended.
fn changed_again(
    epoch: &ParametrizerPartitionEpoch,
    partitions: u16,
) -> ParametrizerPartitionEpoch {
    ParametrizerPartitionEpoch::changed(Some(epoch), epoch.partitions, inherited(partitions))
}

impl TestNode {
    /// Takes the registry of the stopped partition `unit` from this node, which then stands for one
    /// that takes the partition over and got nothing from the node that ran it.
    fn lose_registry(&self, unit: Unit) {
        let lost = self
            .runtime
            .inner
            .replicated_branch_lifecycles
            .remove(&self.registry_of(unit));
        assert!(lost.is_some(), "the partition stored a registry");
    }
}

/// A partition that starts again knows which branches it has, but not that another partition has a
/// copy of one, nor what its replicas have. The other partitions' catalogs name the keys they gave
/// it, and it offers its replicas a new registry. The replicas report that one, while they may have
/// reported the last to the owner before.
#[nervix_primitives::test]
async fn a_partition_that_started_again_has_a_key_forgotten_once_the_replica_has_it() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        moving.keep_copies_on(&node, &[REPLICA]).await;
        let moved = moving.is_asked_for(&node).await;

        node.stop_partition(moving.claimant).await;
        let left = node.offered_registry(moving.claimant);
        node.start_partitions(&scheduled_with_copies(
            &moving.epoch,
            &[moving.claimant],
            &[REPLICA],
        ))
        .await;
        node.take_keys_over(moving.claimant).await;
        moving
            .stays(&node, "the replica reported nothing to the new owner")
            .await;
        let offered = node.offered_registry(moving.claimant);
        assert!(
            offered > left,
            "the replica has no news to report: it is offered revision {offered}, and the stopped \
             partition had offered {left}"
        );

        node.replica_stored_registry(REPLICA, moving.claimant);
        node.take_keys_over(moving.claimant).await;
        assert_eq!(moving.is_asked_for(&node).await, moved);
        moving.has_moved(&node).await;
    }
}

/// The node that takes a lost partition over goes on from what its replica had, which can be from
/// before the partition took a key over. The former partition still has the key's branch, and gives
/// it to the new owner as well.
#[nervix_primitives::test]
async fn a_partition_lost_before_its_replica_had_a_key_takes_it_from_the_former_one_again() {
    for inherited in [false, true] {
        let (node, moving) = if inherited {
            KeyToMove::start_inherited().await
        } else {
            KeyToMove::start().await
        };
        moving.keep_copies_on(&node, &[REPLICA]).await;
        let moved = moving.is_asked_for(&node).await;

        node.stop_partition(moving.claimant).await;
        node.lose_registry(moving.claimant);
        node.start_partitions(&scheduled_with_copies(
            &moving.epoch,
            &[moving.claimant],
            &[REPLICA],
        ))
        .await;
        node.take_keys_over(moving.claimant).await;
        assert_eq!(
            node.lifetime_of(moving.claimant, &moving.key).await,
            moved,
            "the new owner goes on with the branch, inherited: {inherited}"
        );
        moving
            .stays(&node, "the new owner's replica has nothing of the key")
            .await;

        node.replica_stored_registry(REPLICA, moving.claimant);
        node.take_keys_over(moving.claimant).await;
        assert_eq!(moving.is_asked_for(&node).await, moved);
        moving.has_moved(&node).await;
    }
}

/// A topic can grow again before the replica has a key. Only the key's partition knows that the
/// former one has a copy, so it goes on owing the forget.
#[nervix_primitives::test]
async fn a_key_is_forgotten_although_the_topic_grew_again_before_the_replica_had_it() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let moved = moving.is_asked_for(&node).await;

    let epoch = changed_again(&moving.epoch, 12);
    let moving = KeyToMove {
        key: inherited_tenant("acme", 5, &epoch),
        epoch,
        ..moving
    };
    moving.keep_copies_on(&node, &[REPLICA]).await;
    node.take_keys_over(moving.claimant).await;
    moving
        .stays(&node, "the replica has nothing of the key yet")
        .await;

    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(moving.is_asked_for(&node).await, moved);
    moving.has_moved(&node).await;
}

/// The former partition goes on knowing to whom it gave the key as well. Taken for one that lives
/// there, the branch would go on in both partitions. In the new change no record has shown yet where
/// the key belongs, so the first one decides, and here that is an older one: the former partition
/// takes the branch back.
///
/// The other partition then has nothing more to do with the branch. Its copy waits to be forgotten,
/// and the one it was to have forgotten itself is gone. So a newer record there begins a branch of
/// its own, and waits for no replica of either partition.
#[nervix_primitives::test]
async fn a_branch_that_an_older_record_took_back_goes_on_in_one_partition() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let moved = moving.is_asked_for(&node).await;

    let epoch = changed_again(&moving.epoch, 12);
    node.apply_and_maintain(&scheduled_with_copies(
        &epoch,
        &[moving.holder, moving.claimant],
        &[REPLICA],
    ))
    .await;
    node.activate().await;
    let [older, newer] = [1, 5].map(|partition| inherited_tenant("acme", partition, &epoch));
    let taken_back = node
        .place(&older, at(3))
        .await
        .assured("the partition that has the branch gives it back");
    assert_eq!(taken_back, moved, "the branch goes on");
    assert!(
        node.holds(moving.claimant, &newer).await,
        "no replica of the partition that has the branch now has it"
    );

    let began = timeout(HANG_GUARD, node.place(&newer, at(4)))
        .await
        .assured("a record waits for no replica of a partition")
        .assured("the partition begins a branch for the record");
    assert_ne!(began, moved, "a branch goes on in one partition");

    node.replica_stored_registry(REPLICA, moving.holder);
    node.take_keys_over(moving.holder).await;
    assert_eq!(node.lifetime_of(moving.holder, &older).await, moved);
    assert_eq!(
        node.lifetime_of(moving.claimant, &newer).await,
        began,
        "the forget is for the branch that went back"
    );
    assert_eq!(
        node.pending(&epoch),
        1,
        "the former partition still publishes its removal until its replica confirms it"
    );
    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    node.take_keys_over(moving.holder).await;
    let mut changes = node.runtime.inner.partition_holdings.subscribe();
    let settled = timeout(HANG_GUARD, async {
        loop {
            {
                let _seen = changes.borrow_and_update();
            }
            if node.pending(&epoch) == 0 {
                break;
            }
            changes
                .changed()
                .await
                .assured("the runtime still publishes partition holdings");
        }
    })
    .await;
    let holdings =
        node.runtime
            .partition_transition_holdings(&domain("default"), &by_tenant(), epoch.number);
    assert!(
        settled.is_ok(),
        "the confirmed removal lets the transition settle: {holdings:?}"
    );
}

/// A claim can end early and the topic grow again before the partition makes up for it. It takes the
/// branch over all the same, but the record it was given for is from before that growth. Only the
/// key's next record shows where the branch belongs now, and the partition it comes to still finds
/// the branch.
#[nervix_primitives::test]
async fn a_branch_given_for_a_record_of_an_earlier_change_goes_on_where_the_next_one_comes() {
    let (node, first) = KeyToMove::start_inherited().await;
    let released = node.lifetime_of(first.holder, &first.key).await;
    node.ask(first.release())
        .await
        .assured("the former partition releases the key");

    let epoch = changed_again(&first.epoch, 12);
    node.apply(&scheduled(&epoch)).await;
    node.activate().await;
    node.take_keys_over(first.claimant).await;
    assert_eq!(
        node.lifetime_of(first.claimant, &first.key).await,
        released,
        "the partition has the branch that it was given"
    );
    assert_eq!(
        node.pending(&epoch),
        1,
        "no record has shown yet where the branch belongs"
    );

    let next = inherited_tenant("acme", 9, &epoch);
    let goes_on = node
        .place(&next, at(3))
        .await
        .assured("the partition that has the branch gives it on");
    assert_eq!(goes_on, released, "the branch goes on");
    assert!(!node.holds(first.claimant, &next).await);
    assert_eq!(node.pending(&epoch), 0, "the branch is where it belongs");
}

/// A topic whose partitions fall back in number sends the key's records to the former partition
/// again. The branch it still has goes on there, in the lifetime it has in either partition. It
/// waits for nobody, and the forget that comes later leaves it alone.
#[nervix_primitives::test]
async fn a_key_whose_records_came_back_goes_on_in_its_former_partition() {
    let (node, moving) = KeyToMove::start_inherited().await;
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let moved = moving.is_asked_for(&node).await;

    let epoch = changed_again(&moving.epoch, 4);
    let moving = KeyToMove {
        key: inherited_tenant("acme", 1, &epoch),
        epoch,
        ..moving
    };
    moving.keep_copies_on(&node, &[REPLICA]).await;
    let goes_on = timeout(HANG_GUARD, node.place(&moving.key, at(3)))
        .await
        .assured("the partition asks nobody about a branch it has")
        .assured("the partition places a key of its own");
    assert_eq!(goes_on, moved);

    node.replica_stored_registry(REPLICA, moving.claimant);
    node.take_keys_over(moving.claimant).await;
    assert_eq!(
        node.lifetime_of(moving.holder, &moving.key).await,
        moved,
        "the forget is for a branch without records in that partition"
    );
}

/// A key can move on before its first partition has forgotten it. The second one's entry is then
/// what remembers the first copy, so it stays until that copy is gone. In the end the key lies in
/// its third partition alone.
#[nervix_primitives::test]
async fn the_copies_of_a_key_that_moved_twice_go_from_the_oldest_to_the_newest() {
    let (node, first) = KeyToMove::start_inherited().await;
    first.keep_copies_on(&node, &[REPLICA]).await;
    let moved = first.is_asked_for(&node).await;

    let epoch = changed_again(&first.epoch, 12);
    let second = KeyToMove {
        key: inherited_tenant("acme", 9, &epoch),
        holder: first.claimant,
        claimant: Unit::partition(9),
        epoch,
    };
    node.apply_and_maintain(&scheduled_with_copies(
        &second.epoch,
        &[second.holder, second.claimant],
        &[REPLICA],
    ))
    .await;
    node.activate().await;
    assert_eq!(second.is_asked_for(&node).await, moved);
    first
        .stays(&node, "no replica has the key in either new partition")
        .await;
    second
        .stays(&node, "no replica has the key in either new partition")
        .await;

    node.replica_stored_registry(REPLICA, second.claimant);
    node.take_keys_over(second.claimant).await;
    assert!(
        !node.holds(first.holder, &first.key).await,
        "the oldest copy goes first"
    );
    second
        .stays(
            &node,
            "the second partition still owes the oldest copy's end",
        )
        .await;

    node.replica_stored_registry(REPLICA, second.holder);
    node.take_keys_over(second.holder).await;
    node.take_keys_over(second.claimant).await;
    second.has_moved(&node).await;
}
