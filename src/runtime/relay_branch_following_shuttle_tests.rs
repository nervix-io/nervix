//! Relay owners and the parametrizer partition's branch table they follow, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that an observer of a partition's branch table reads each publication
//!   whole and never an older one than it read before, and that a relay owner keeps no part and no
//!   channel of a branch the partition removed, whichever order the removal and a batch of that
//!   branch take.
//! - **Depends on.** The production branch table publication, the relay owner's following of it,
//!   and the model harness's Shuttle runner.
//! - **Must not know.** How a publication crosses nodes, materialized rows or metric series.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{BranchDecisionKind, RelayPayloadKind};
use nervix_model_harness::shuttle::check_dfs;

use super::*;
use crate::{
    runtime::test_fixtures::{
        domain, install_unpaced_test_domain, named, string_branch_key,
        test_relay_boundary_services, test_schema,
    },
    runtime_ack::AckSet,
    runtime_schema::test_runtime_row,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).assured("one string field forms a concrete key")
}

/// The partition's owner creates beta, removes acme and creates acme again, while an observer on
/// the same node reads the table repeatedly. Every table it reads is one the owner published
/// whole, and never older than a table it read before.
#[test]
fn shuttle_an_observer_reads_every_table_publication_whole_and_never_an_older_one() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let domain = domain("default");
                let partition = runtime.install_test_branch_partition(
                    &domain,
                    &named("by_tenant"),
                    Unit::SINGLE,
                    named("node-1"),
                    [(tenant("acme"), 1)],
                );
                // Each published table as its version and the incarnations of acme and beta.
                let tables = [
                    (1, Some(1), None),
                    (2, Some(1), Some(2)),
                    (3, None, Some(2)),
                    (4, Some(3), Some(2)),
                ];
                let service = partition.service.clone();
                let observer = nervix_primitives::task::spawn(async move {
                    let mut last = 0;
                    for _ in 0..4 {
                        let view = service.view.load_full();
                        let read = (
                            view.version,
                            view.entry(&tenant("acme")).map(|entry| entry.incarnation),
                            view.entry(&tenant("beta")).map(|entry| entry.incarnation),
                        );
                        assert!(
                            tables.contains(&read),
                            "an observer read {read:?}, which the owner never published whole"
                        );
                        assert!(
                            read.0 >= last,
                            "an observer read version {} after it had read version {last}",
                            read.0
                        );
                        last = read.0;
                        nervix_primitives::task::yield_now().await;
                    }
                });
                partition.publish(2, [(tenant("beta"), 2, BranchDecisionKind::Create)]);
                nervix_primitives::task::yield_now().await;
                partition.publish(3, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
                nervix_primitives::task::yield_now().await;
                partition.publish(4, [(tenant("acme"), 3, BranchDecisionKind::Create)]);
                observer.await.assured(MODEL_TASK_JOINS);
            });
        },
        Some(256),
    );
}

/// The partition removes acme while acme's batch reaches the relay owner. Whichever comes first,
/// once the owner has followed the removal it keeps no part of acme and acme's channels on the node
/// have ended: a batch taken before the removal made a part the removal ends, and a batch taken
/// after it was delivered and ended the channels its delivery bound.
#[test]
fn shuttle_a_relay_owner_keeps_no_part_or_channel_of_a_branch_its_partition_removed() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let domain = domain("default");
                install_unpaced_test_domain(&runtime, &domain);
                let relay = named::<RelayName>("orders");
                let acme = Some(tenant("acme"));
                let partition = runtime.install_test_branch_partition(
                    &domain,
                    &named("by_tenant"),
                    Unit::SINGLE,
                    named("node-1"),
                    [(tenant("acme"), 1)],
                );
                let services = test_relay_boundary_services();
                let route = services.outbound_slot(
                    &named("node-2"),
                    &relay,
                    RelayPayloadKind::Routed,
                    &acme,
                    Unit::SINGLE,
                );
                let mut changes = runtime
                    .branch_partition_changes(&domain, &named("by_tenant"), Unit::SINGLE)
                    .assured("the test partition is installed");
                let (_ordering, orders) = watch::channel(RelayOwnerOrder::Serve);
                let (_, tenure) = watch::channel(UnitTenure::Stays);
                let mut branches = RelayOwnerBranchState {
                    instances: HashMap::default(),
                    global_metrics: runtime.inner.metrics.resolve_relay_metrics(
                        &domain,
                        &relay,
                        Unit::SINGLE,
                        None,
                        RELAY_BUFFER_DIRECTION_CONCRETE,
                        None,
                    ),
                    physical_node_id: None,
                    parametrizer: Some(named("by_tenant")),
                    orders,
                    tenure,
                    executor: runtime.executor().clone(),
                    session_executor: runtime.executor().clone(),
                };
                let remover = nervix_primitives::task::spawn(async move {
                    partition.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
                });
                let batch = RelayRecordBatch::single(
                    test_schema(&[]),
                    acme.clone(),
                    test_runtime_row([]),
                    AckSet::empty(),
                )
                .assured("the batch builds");
                runtime
                    .fanout_relay_owner_batch(
                        &domain,
                        &relay,
                        Unit::SINGLE,
                        &services,
                        &mut branches,
                        batch,
                    )
                    .await
                    .assured("the owner delivers the batch");
                remover.await.assured(MODEL_TASK_JOINS);
                changes
                    .changed()
                    .await
                    .assured("the partition publishes the removal");
                branches.follow_partition(&runtime, &domain, &relay, Unit::SINGLE, &services);
                assert!(
                    !branches.instances.contains_key(&tenant("acme")),
                    "the owner keeps no part of a branch the partition removed"
                );
                assert!(
                    route.cancellation().is_cancelled(),
                    "the removed branch's channels on the node have ended"
                );
            });
        },
        Some(256),
    );
}
