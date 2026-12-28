//! What a follower reads of its owner's decisions while they arrive, and a record that waits for
//! one of them.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;

use super::{
    counted_ahead_tests::{ScheduledPartition, by_tenant, hear, hear_table, node},
    tests::{at, clock_at, ordered, subject, tenant},
    *,
};
use crate::runtime::test_fixtures::{domain, schedule_parametrizer};

#[test]
fn shuttle_a_follower_sees_whole_eviction_and_a_late_report_cannot_revive_it() {
    nervix_model_harness::shuttle::check_dfs(
        || {
            shuttle::future::block_on(async {
                let a = tenant("A");
                let b = tenant("B");
                let mut owner = ParametrizerPartition::new(
                    subject(),
                    Some(NonZeroUsize::new(1).expect("positive limit")),
                    std::time::Duration::from_secs(60),
                    Vec::new(),
                    tenant_order(),
                    nervix_models::CheckpointLineage::new(1).into(),
                );
                let first = owner.place(ordered(&a), at(1));
                let old = first.incarnation;
                let service = ParametrizerPartitionService::new(
                    subject(),
                    Some(owner),
                    ClusterNodeName::parse("node-1").expect("valid owner"),
                    tenant_order(),
                    1,
                    clock_at(at(0)),
                    ServiceOrigin::default(),
                );
                let writer = service.clone();
                let b_writer = b.clone();
                let a_report = a.clone();
                let publishing = nervix_primitives::task::spawn(async move {
                    let mut guard = writer.owner.lock().await;
                    let owner = guard.as_mut().expect("this node owns the partition");
                    let placed = owner.place(ordered(&b_writer), at(2));
                    writer.publish(
                        &placed.publication.expect("capacity changes the table"),
                        &FormerViews::default(),
                    );
                    assert!(!owner.report(&a_report, old, at(3)).0);
                });
                let reading = service.clone();
                let a_reader = a.clone();
                let b_reader = b.clone();
                let observing = nervix_primitives::task::spawn(async move {
                    let view = reading.view.load_full();
                    assert_ne!(
                        view.entry(&a_reader).is_some(),
                        view.entry(&b_reader).is_some()
                    );
                });
                publishing.await.assured("the owner finishes publication");
                observing.await.assured("the follower finishes its read");
                let final_view = service.view.load();
                assert!(final_view.entry(&a).is_none());
                assert!(final_view.entry(&b).is_some());
            });
        },
        Some(1000),
    );
}

/// What ends the wait of a record for a draining branch.
#[derive(Debug, Clone, Copy)]
enum WaitEnd {
    /// The owner removes the branch.
    Removal,
    /// The owner asks this node, which it does not follow, so the node gives the table back.
    TableGivenBack,
    /// Another owner has the partition.
    NextOwner,
}

/// Invariant: a record that waits for a draining branch hears of whatever ends its wait, wherever
/// that lands against its look at the table and its wait. Nothing else wakes the record in this
/// model, so one that missed it would wait for good, which Shuttle reports as a deadlock.
#[test]
fn shuttle_a_record_that_waits_for_a_draining_branch_hears_what_ends_its_wait() {
    for end in [
        WaitEnd::Removal,
        WaitEnd::TableGivenBack,
        WaitEnd::NextOwner,
    ] {
        check_interleavings(move || {
            shuttle::future::block_on(a_record_waiting_for_a_draining_branch(end));
        });
    }
}

async fn a_record_waiting_for_a_draining_branch(end: WaitEnd) {
    let runtime = Runtime::default();
    schedule_parametrizer(&runtime, &domain("default"));
    let schedule_on = |owner| ScheduledPartition::followed(PartitionEpochNumber::FIRST, owner);
    let key = tenant("acme");
    let service = schedule_on(node("node-2")).install(&runtime);
    assert!(hear_table(&runtime, &service, 1, [(key.clone(), 1)]));
    assert!(hear(&runtime, &service, &key, 1, BranchDecisionKind::Drain));
    let waiting = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let key = key.clone();
        async move {
            runtime
                .wait_for_draining_branch(&domain("default"), &by_tenant(), &key)
                .await;
        }
    });

    match end {
        WaitEnd::Removal => {
            assert!(hear(
                &runtime,
                &service,
                &key,
                1,
                BranchDecisionKind::Remove
            ));
        }
        WaitEnd::TableGivenBack => {
            let answer = service.work_of_living(&[], &FormerViews::default());
            assert_eq!(answer, Some(Vec::new()), "nobody asked about a branch");
        }
        WaitEnd::NextOwner => {
            let next = schedule_on(node("node-3")).install(&runtime);
            assert!(hear_table(&runtime, &next, 1, [(key, 1)]));
        }
    }

    waiting
        .await
        .assured("Shuttle fails the execution when a model task panics");
}
