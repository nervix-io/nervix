//! A look for a partition's service that races the rollback of a failed schedule, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the service of a partition epoch is found at every moment of the
//!   rollback that puts it back in its place.
//! - **Depends on.** The production installation, rollback and lookup of partition services, and the
//!   Shuttle runner of the model harness.
//! - **Must not know.** Why the schedule failed, or what the service decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;

use super::super::{tests::subject, *};

/// This node's service of a partition that `node-2` owns.
fn service_of(
    runtime: &Runtime,
    subject: BranchPartitionSubject,
) -> Arc<ParametrizerPartitionService> {
    let freeze = OwnershipHandoffFreezeState::of_unit(runtime, partition_key(&subject));
    let changes = runtime.parametrizer_branch_changes(&subject.domain, &subject.parametrizer);
    ParametrizerPartitionService::new(
        subject,
        None,
        ClusterNodeName::parse("node-2").expect("the check names a valid node"),
        RelayPartitioning::Whole,
        tenant_order(),
        runtime.next_branch_place_request(),
        freeze,
        None,
        changes,
    )
}

/// A schedule that begins the partition's next epoch sets the service of the current one aside and
/// then fails. Its rollback puts that service back while a question of the current epoch looks for
/// it. The question finds it wherever its looks land: whoever does not find the service takes the
/// partition for gone, and the partition's maintenance would end over it.
fn a_look_racing_a_rollback() {
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let current = service_of(&runtime, subject());
        runtime.install_partition_service(&current, None);
        let installed = runtime.snapshot_parametrizer_partition_services(&subject().domain);
        runtime
            .inner
            .previous_parametrizer_partitions
            .insert((partition_key(&subject()), subject().epoch), current);
        runtime.install_partition_service(
            &service_of(
                &runtime,
                BranchPartitionSubject {
                    epoch: subject().epoch.next(),
                    ..subject()
                },
            ),
            None,
        );

        let looking = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            async move { runtime.branch_partition_service(&subject()).is_ok() }
        });
        runtime
            .restore_parametrizer_partition_services(&subject().domain, installed)
            .await;
        let found = looking
            .await
            .assured("Shuttle fails the execution when a model task panics");
        assert!(
            found,
            "a service that a rollback puts back is never missing"
        );
    });
}

#[test]
fn shuttle_a_service_put_back_by_a_failed_schedule_is_found_all_along() {
    check_interleavings(a_look_racing_a_rollback);
}
