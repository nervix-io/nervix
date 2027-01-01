//! What a follower reads of its owner's decisions while they arrive, a record that waits for one of
//! them, and a unit that misses its branch in the next owner's list.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_interleavings, check_spinning_interleavings};

use super::{
    counted_ahead_tests::{
        ScheduledPartition, by_tenant, count_in, hear, hear_table, hear_table_of, node,
    },
    tests::{at, clock_at, ordered, subject, tenant},
    *,
};
use crate::runtime::{
    branch_work::BranchEnd,
    test_fixtures::{domain, schedule_parametrizer},
};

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

/// Invariant: a unit that no longer finds its branch in the partition's list learns from the branch
/// how it ended, whenever the next owner's list lands against its look. A unit that found nothing
/// there could not tell a loss from an end that the partition decided.
///
/// A unit looks with every batch, so the modeled one looks until it meets the next owner's list. One
/// look alone is nearly always over before the list lands.
#[test]
fn shuttle_a_unit_that_misses_its_branch_in_the_list_learns_how_it_ended() {
    check_spinning_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::default();
            let schedule_on =
                |owner| ScheduledPartition::followed(PartitionEpochNumber::FIRST, owner);
            let key = tenant("beta");
            let lost = schedule_on(node("node-2")).install(&runtime);
            assert!(hear_table(&runtime, &lost, 4, [(key.clone(), 4)]));
            let branch = count_in(&lost, &key, 4);
            let next = schedule_on(node("node-3")).install(&runtime);

            let looking = nervix_primitives::task::spawn({
                let next = next.clone();
                let key = key.clone();
                let branch = branch.clone();
                async move {
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        let list = next.view.load_full();
                        if list.owner.is_some() {
                            assert!(list.entry(&key).is_none());
                            assert_eq!(branch.end(), Some(BranchEnd::Lost));
                            return;
                        }
                        nervix_primitives::task::yield_now().await;
                    }
                }
            });
            let start = recovered_table_start(3, at(10));
            assert!(hear_table_of(&runtime, &next, start, 3, []));
            looking
                .await
                .assured("Shuttle fails the execution when a model task panics");

            assert_eq!(branch.end(), Some(BranchEnd::Lost));
        });
    });
}
