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
    expiry::tests::{drain_idle, remove_drained},
    tests::{at, clock_at, ordered, subject, tenant},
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
        tenant_order(),
        1,
        clock_at(at(0)),
        ServiceOrigin::default(),
    );
    let former = FormerViews::default();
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
    assert!(service.publish(&created, &former));
    let view = service.view.load_full();
    assert_eq!(view.version, created.version);
    assert!(
        !changes
            .has_changed()
            .assured("the service keeps its sender"),
        "a creation takes no branch away from a follower"
    );

    // The registry that no longer names the expired branch could not be stored.
    let _drained = drain_idle(owner, at(60_002)).expect("the idle branch drains");
    remove_drained(owner).expect("the drained branch is removed");
    let next = owner
        .place(ordered(&tenant("B")), at(60_003))
        .publication
        .expect("a new key is a decision");
    assert!(
        !service.publish(&next, &former),
        "a view that missed a decision does not take the next one"
    );
    let view = service.view.load_full();
    assert_eq!(view.version, created.version);
    assert!(
        view.entry(&tenant("A")).is_some(),
        "a follower sees no removal before it is durable"
    );

    service.replace_from_owner(owner, &former);
    let view = service.view.load_full();
    assert_eq!(
        view.keys().collect::<Vec<_>>(),
        owner.table.branches.keys().collect::<Vec<_>>(),
        "replacing from the owner keeps the table's key order"
    );
    assert!(view.entry(&tenant("A")).is_none());
    assert!(view.entry(&tenant("B")).is_some());
    assert!(
        changes
            .has_changed()
            .assured("the service keeps its sender")
    );
    changes.mark_unchanged();

    let drained = drain_idle(owner, at(120_004)).expect("the idle branch drains");
    assert!(service.publish(&drained, &former));
    let expired = remove_drained(owner).expect("the drained branch is removed");
    assert!(service.publish(&expired, &former));
    assert!(service.view.load().entry(&tenant("B")).is_none());
    assert!(
        changes
            .has_changed()
            .assured("the service keeps its sender"),
        "a removal wakes the followers that hold the branch"
    );
}
