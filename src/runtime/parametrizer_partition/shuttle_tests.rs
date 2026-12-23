use meticulous::ResultExt as _;

use super::{
    tests::{at, clock_at, subject, tenant},
    *,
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
                    NonZeroUsize::new(1).expect("positive limit"),
                    std::time::Duration::from_secs(60),
                    Vec::new(),
                    BranchRegistry::new(),
                    nervix_models::CheckpointLineage::new(1).into(),
                );
                let first = owner.place(a.clone(), at(1));
                let old = first.incarnation;
                let service = ParametrizerPartitionService::new(
                    subject(),
                    Some(owner),
                    ClusterNodeName::parse("node-1").expect("valid owner"),
                    RelayPartitioning::Whole,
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
                    let placed = owner.place(b_writer, at(2));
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
