//! What races a schedule that installs the partitions of a node or fails to, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant that the service of a partition epoch is found at every moment of the
//!   rollback that puts it back in its place. The invariant that a key which a schedule brings back
//!   to its former partition is forgotten there once more, whenever its new partition looked for
//!   the keys it has yet to take over.
//! - **Depends on.** The production installation, rollback and lookup of partition services, the
//!   takeover of moved keys, and the Shuttle runner of the model harness.
//! - **Must not know.** Why a schedule fails or gives a partition to another node, or how a node
//!   came by the registry it starts a partition from.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_interleavings, check_pct, check_random};

use super::super::{
    tests::{at, clock_at, subject, tenant},
    transition_tests::{begin_transition, changed_epoch, direct, keep_registry, local, scheduled},
    *,
};
use crate::{
    registry::ExecutionRevision,
    runtime::{
        domain_execution::DomainRoutingSnapshot,
        test_fixtures::{
            branch_lifecycle_snapshot, domain, install_test_domain_revision,
            install_unpaced_test_domain, named,
        },
    },
};

/// This node's service of a partition that `node-2` owns.
fn service_of(
    runtime: &Runtime,
    subject: BranchPartitionSubject,
) -> Arc<ParametrizerPartitionService> {
    let origin = ServiceOrigin::on(runtime, &subject);
    ParametrizerPartitionService::new(
        subject,
        None,
        ClusterNodeName::parse("node-2").expect("the check names a valid node"),
        tenant_order(),
        runtime.next_branch_place_request(),
        clock_at(at(0)),
        origin,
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
        runtime.install_partition_service(&current);
        let installed = runtime.snapshot_parametrizer_partition_services(&subject().domain);
        runtime
            .inner
            .previous_parametrizer_partitions
            .insert((partition_key(&subject()), subject().epoch), current);
        runtime.install_partition_service(&service_of(
            &runtime,
            BranchPartitionSubject {
                epoch: subject().epoch.next(),
                ..subject()
            },
        ));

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

/// A parametrizer went from two partitions to one. That one has taken beta over from partition 1,
/// which `node-2` runs and which has forgotten the key. Now a schedule gives partition 1 to this
/// node, whose copy of its registry is older and still names beta.
///
/// The new partition looks twice, at any moment of this, for keys it has yet to take over. A look may
/// still hear from partition 1 as `node-2` runs it, and find nothing. The first look after the
/// schedule finds beta in partition 1 all the same, and has it forgotten there once more.
fn a_look_racing_a_schedule_that_brings_a_key_back() {
    const OWNED: &str = "this node keeps the owner of the partition";
    const JOINS: &str = "Shuttle fails the execution when a model task panics";
    shuttle::future::block_on(async {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let (before, after) = (direct(2), direct(1));
        let epoch = changed_epoch(before, after);
        let schedule = scheduled(&epoch);
        runtime.install_schedule_state_identities(&schedule);
        let revision = ExecutionRevision::from_scheduled(&schedule)
            .assured("the fixture schedules a complete domain revision");
        install_test_domain_revision(
            &runtime,
            &domain,
            revision.clone(),
            DomainRoutingSnapshot::default(),
        );
        let clock = runtime
            .domain_clock_lifecycle(&domain)
            .assured("this node has the domain");

        let beta = tenant("beta");
        let install = async |unit, owner| {
            let partition = runtime.install_test_owned_branch_partition_of_epoch(
                &domain,
                &named("by_tenant"),
                unit,
                epoch.number,
                owner,
            );
            if unit == Unit::SINGLE {
                partition.place(&beta, at(1)).await;
            }
            let service = partition.service;
            let mut guard = service.owner.lock().await;
            begin_transition(&runtime, guard.as_mut().assured(OWNED), before, after);
            drop(guard);
            service
        };
        let current = install(Unit::SINGLE, local()).await;
        install(Unit::partition(0), local()).await;
        let former = install(Unit::partition(1), named("node-2"))
            .await
            .subject
            .clone();
        let older = branch_lifecycle_snapshot(1, &[Some(beta.clone())]);
        keep_registry(&runtime, former.unit, older);

        let looking = nervix_primitives::task::spawn({
            let runtime = runtime.clone();
            let clock = clock.clone();
            let current = current.clone();
            async move {
                for _ in 0..2 {
                    runtime.claim_moved_keys(&current, &clock).await;
                }
            }
        });
        runtime
            .install_parametrizer_partitions(&domain, &revision, &local())
            .await
            .assured("this node installs the partitions of the schedule");
        looking.await.assured(JOINS);
        runtime.claim_moved_keys(&current, &clock).await;
        runtime
            .finish_queued_partition_forgets_for_test(&current, &clock)
            .await;
        // An earlier look can start a forget before the replacement holder is installed. Its
        // worker then finishes withheld; the next maintenance look retries after installation.
        runtime.claim_moved_keys(&current, &clock).await;
        runtime
            .finish_queued_partition_forgets_for_test(&current, &clock)
            .await;

        let former = runtime
            .branch_partition_service(&former)
            .assured("this node runs the partition now");
        {
            let guard = former.owner.lock().await;
            let owner = guard.as_ref().assured(OWNED);
            assert!(
                !owner.registry.contains_key(&beta),
                "nobody asked the partition to forget the key it came back with"
            );
        }
        {
            let guard = current.owner.lock().await;
            let owner = guard.as_ref().assured(OWNED);
            assert!(owner.registry.contains_key(&beta));
        }
        // The new owner's departure settling, maintenance, and registry announcers end with the
        // model.
        former.settling.end();
        let maintenance = former.maintenance.lock().take();
        if let Some(maintenance) = maintenance {
            maintenance.abort();
            let _ = maintenance.await;
        }
        runtime.inner.state_replication_tasks.close();
        runtime.inner.state_replication_tasks.wait().await;
    });
}

#[test]
fn shuttle_a_key_that_a_schedule_brings_back_is_forgotten_whenever_its_partition_looks() {
    const SCHEDULES: usize = 1_000;
    const PCT_DEPTH: usize = 3;

    // Installing the replacement holder starts its maintenance task. Its fair select requests
    // modeled random data, which a depth-first search cannot supply.
    check_random(a_look_racing_a_schedule_that_brings_a_key_back, SCHEDULES);
    check_pct(
        a_look_racing_a_schedule_that_brings_a_key_back,
        SCHEDULES,
        PCT_DEPTH,
    );
}
