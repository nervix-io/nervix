//! A parametrizer partition's branch table and the relay parts that follow it, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that an observer of a partition's branch table reads each publication
//!   whole and never an older one than it read before, and that a node keeps no part and no channel
//!   of a branch the partition removed, whichever order the removal and a batch of that branch take.
//! - **Depends on.** The production branch table publication, the relay boundary, and the model
//!   harness's Shuttle runner.
//! - **Must not know.** How a publication crosses nodes, materialized rows or metric series.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::BranchDecisionKind;
use nervix_model_harness::shuttle::{check_dfs, check_interleavings};

use super::{
    tests::following_tests::{TenantRelays, bound, concrete, tenant},
    *,
};
use crate::runtime_ack::AckOutcome;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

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
                    [(concrete("acme"), 1)],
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
                            view.entry(&concrete("acme")).map(|entry| entry.incarnation),
                            view.entry(&concrete("beta")).map(|entry| entry.incarnation),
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
                partition.publish(2, [(concrete("beta"), 2, BranchDecisionKind::Create)]);
                nervix_primitives::task::yield_now().await;
                partition.publish(3, [(concrete("acme"), 1, BranchDecisionKind::Remove)]);
                nervix_primitives::task::yield_now().await;
                partition.publish(4, [(concrete("acme"), 3, BranchDecisionKind::Create)]);
                observer.await.assured(MODEL_TASK_JOINS);
            });
        },
        Some(256),
    );
}

/// The partition removes acme while a batch of acme is on its way into the relay. The batch reaches
/// the relay's reader and is acknowledged whichever comes first. Once nothing of it is left, this
/// node keeps no part of acme, and the channel on which acme's producers here reach the relay's
/// owner has ended with it.
#[test]
fn shuttle_a_relay_keeps_no_part_or_channel_of_a_branch_its_partition_removed() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = Arc::new(TenantRelays::following([("acme", 1)]));
            let mut reader = relays
                .orders
                .fanout
                .register_reader(&test_reader("reader"), AckMode::Attached);
            let producer = bound(&relays.orders, "acme", Some(1));
            let channel = {
                let part = producer.part();
                StdArc::downgrade(&part.ingress(&part.unit().owner_route()))
            };
            let (source, completion) = AckSet::root();
            let batch = valued_batch(tenant("acme"), 1, source);
            let sender = nervix_primitives::task::spawn({
                let relays = relays.clone();
                async move {
                    relays
                        .send(&batch)
                        .await
                        .assured("a removed branch's batch is taken too");
                    batch.ack_success();
                    drop(producer);
                }
            });
            relays
                .partition
                .publish(2, [(concrete("acme"), 1, BranchDecisionKind::Remove)]);

            let taken = reader.recv().await.assured("the relay keeps its reader");
            assert_eq!(value_of(&taken), 1);
            taken.ack_success();
            sender.await.assured(MODEL_TASK_JOINS);
            assert_eq!(completion.wait().await, AckOutcome::Ack);
            assert!(
                !relays.has_branch("acme"),
                "nothing of a removed branch stays once nothing uses it"
            );
            assert!(
                channel.upgrade().is_none(),
                "the removed branch's channel to the relay's owner has ended"
            );
        });
    });
}
