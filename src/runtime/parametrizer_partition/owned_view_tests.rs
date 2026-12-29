//! What the node that owns a partition shows of its table.
//!
//! Layer: test harness.
//! - **Owns.** The claim that the owner's node keeps each branch of its table once and shows no
//!   removal before it is durable.
//! - **Depends on.** The production owner and the service that shows its table on the same node.
//! - **Must not know.** How a change reaches a follower, or what reads a view.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;

use super::{
    tests::{at, ordered, subject, tenant},
    *,
};

#[test]
fn a_node_shows_the_table_it_owns_without_a_removal_that_is_not_durable() {
    let owner = ParametrizerPartition::new(
        subject(),
        Some(NonZeroUsize::new(8).expect("positive limit")),
        std::time::Duration::from_secs(60),
        Vec::new(),
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    let service = ParametrizerPartitionService::new(
        subject(),
        Some(owner),
        ClusterNodeName::parse("node-1").expect("valid owner"),
        RelayPartitioning::Whole,
        tenant_order(),
        1,
        Default::default(),
        None,
        Arc::default(),
    );
    let mut changes = service.changes();
    let mut guard = service
        .owner
        .try_lock()
        .assured("only this test uses the partition");
    let owner = guard.as_mut().assured("the service owns its partition");

    let created = owner
        .place(ordered(&tenant("A")), at(1))
        .publication
        .expect("a new key is a decision");
    assert!(service.publish_own(owner, &created));
    let view = service.view.load_full();
    assert!(
        view.branches.is_version_of(&owner.table.branches),
        "the owner's node keeps each branch of its table once"
    );
    assert_eq!(view.version, created.version);
    assert!(
        !changes
            .has_changed()
            .assured("the service keeps its sender"),
        "a creation takes no branch away from a follower"
    );

    // The registry that no longer names the expired branch could not be stored.
    owner.expire(at(60_002)).expect("the idle branch expires");
    let next = owner
        .place(ordered(&tenant("B")), at(60_003))
        .publication
        .expect("a new key is a decision");
    assert!(
        !service.publish_own(owner, &next),
        "a view that missed a decision does not take the next one"
    );
    let view = service.view.load_full();
    assert_eq!(view.version, created.version);
    assert!(
        view.entry(&tenant("A")).is_some(),
        "a follower sees no removal before it is durable"
    );

    service.replace_from_owner(owner);
    let view = service.view.load_full();
    assert!(view.entry(&tenant("A")).is_none());
    assert!(view.entry(&tenant("B")).is_some());
    assert!(
        changes
            .has_changed()
            .assured("the service keeps its sender")
    );
    changes.mark_unchanged();

    let expired = owner.expire(at(120_004)).expect("the idle branch expires");
    assert!(service.publish_own(owner, &expired));
    assert!(service.view.load().entry(&tenant("B")).is_none());
    assert!(
        changes
            .has_changed()
            .assured("the service keeps its sender"),
        "a removal wakes the followers that hold the branch"
    );
}
