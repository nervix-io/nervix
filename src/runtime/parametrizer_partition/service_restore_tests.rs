//! How a node puts a domain's partition services back after a change of its graph failed.
//!
//! Layer: test harness.
//!
//! - **Owns.** The proof that a partition whose units run on can be read at every moment of that,
//!   that the service of a partition the change had taken away is never missing, and that nobody
//!   goes by the table of a service that was out of its place before the owner confirmed it.
//! - **Depends on.** The installed partition services and the runtime test fixtures.
//! - **Must not know.** Why the change failed, or how its other steps are taken back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::FutureExt as _;

use super::{tests::tenant, *};
use crate::runtime::test_fixtures::{domain, install_unpaced_test_domain, named};

/// A change replaced the service of one partition and added another partition, and then failed. The
/// units of the partitions that stay run on all the while, and each reads its branches through its
/// partition's service. Whoever finds none takes it that the unit is ending and waits for that, so
/// each partition can be read however long the replaced service takes to end.
#[nervix_primitives::test]
async fn a_failed_change_puts_every_partition_service_back_without_a_gap() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let install = |unit| {
        runtime
            .install_test_owned_branch_partition(&domain, &parametrizer, unit, named("node-1"))
            .service
    };
    let readable = |unit| {
        runtime
            .branch_partition_view_for_unit(&domain, &parametrizer, unit)
            .is_ok()
    };
    let [untouched, replaced, added] = [0, 1, 2].map(Unit::partition);
    let before = [install(untouched), install(replaced)];
    let snapshot = runtime.snapshot_parametrizer_partition_services(&domain);
    let replacement = install(replaced);
    install(added);

    let busy = replacement.owner.lock().await;
    let mut restoring = pin!(runtime.restore_parametrizer_partition_services(&domain, snapshot));
    assert!(
        restoring.as_mut().now_or_never().is_none(),
        "the replaced service ends only once its owner is free"
    );
    for unit in [untouched, replaced] {
        assert!(
            readable(unit),
            "{unit:?} can be read while the services come back"
        );
    }

    drop(busy);
    restoring.await;
    for service in &before {
        let installed = runtime
            .inner
            .parametrizer_partitions
            .get(&partition_key(&service.subject));
        assert!(
            installed.is_some_and(|installed| Arc::ptr_eq(&installed, service)),
            "the service of {:?} is the one from before the change",
            service.subject.unit
        );
        assert!(
            !service.is_superseded(),
            "the restored service of {:?} is active again and no longer superseded",
            service.subject.unit
        );
        assert!(readable(service.subject.unit));
    }
    assert!(!readable(added), "the partition the change added is gone");
    runtime.clear_parametrizer_partitions(&domain).await;
}

/// While a change had another service in the place of this one, this one took no news of the
/// partition's owner. Meanwhile a statement may have had the owner confirm the table of that other
/// one, and a unit may have come to need that one confirmed. Once the change failed and this service
/// is back, whoever changes or lists the branches goes by its table only after the owner confirmed
/// it.
#[nervix_primitives::test]
async fn a_service_that_came_back_serves_nobody_before_its_owner_confirmed_its_table() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let follow = || {
        runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-2"),
            [(tenant("acme"), 1)],
        )
    };
    let to_change = || runtime.branch_table_to_change(&domain, &parametrizer, Unit::SINGLE);
    let to_list = || {
        runtime
            .settled_branch_table(&domain, &parametrizer, Unit::SINGLE)
            .ok()
    };
    let before = follow();
    let snapshot = runtime.snapshot_parametrizer_partition_services(&domain);
    follow();
    assert!(
        to_change().is_some() && to_list().is_some(),
        "nobody doubts this table"
    );

    runtime
        .restore_parametrizer_partition_services(&domain, snapshot)
        .await;
    assert!(
        to_change().is_none() && to_list().is_none(),
        "the table may lack what the owner decided meanwhile"
    );

    before
        .receive_complete_table(7, ["acme", "beta"].map(|name| (tenant(name), 1)))
        .await;
    for table in [to_change(), to_list()] {
        let table = table.assured("the owner brought its complete table");
        assert_eq!(table.version, 7);
    }
    runtime.clear_parametrizer_partitions(&domain).await;
}

/// A change took a partition away, and so staged its service for the nodes that still run the
/// graph from before. When the change fails, the service can be found at every moment of its return,
/// so the task that expires and saves the partition's branches, which ends once it finds none, goes
/// on.
#[nervix_primitives::test]
async fn a_failed_change_brings_a_staged_partition_back_without_a_gap() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let service = runtime
        .install_test_owned_branch_partition(
            &domain,
            &named::<ParametrizerName>("by_tenant"),
            Unit::partition(1),
            named("node-1"),
        )
        .service;
    let is_found = || match runtime.branch_partition_service(&service.subject) {
        Ok(found) => Arc::ptr_eq(&found, &service),
        Err(_) => false,
    };
    let snapshot = runtime.snapshot_parametrizer_partition_services(&domain);
    runtime.move_stale_partition_services(&domain, &[]);
    assert!(is_found(), "a staged service is found by its epoch");
    assert!(runtime.inner.parametrizer_partitions.all().is_empty());

    let busy = service.owner.lock().await;
    let mut restoring = pin!(runtime.restore_parametrizer_partition_services(&domain, snapshot));
    assert!(
        restoring.as_mut().now_or_never().is_none(),
        "the service comes back once its owner is free"
    );
    assert!(is_found(), "the service is found while it comes back");
    drop(busy);
    restoring.await;

    assert!(is_found(), "the service is back in its place");
    assert!(
        runtime
            .inner
            .previous_parametrizer_partitions
            .all()
            .is_empty(),
        "nothing is staged any more"
    );
    runtime.clear_parametrizer_partitions(&domain).await;
}

/// Partition service snapshots, prior-epoch retirement, and activation walks all come from
/// concurrent hash maps whose order every process draws anew. Each walk sorts its partition keys
/// first so repeated runs retire and activate partitions in the same canonical order.
#[nervix_primitives::test]
async fn partition_service_snapshot_and_activation_order_are_independent_of_map_order() {
    let domain = domain("default");
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let expected_units = (0..8).map(Unit::partition).collect::<Vec<_>>();

    for _ in 0..16 {
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain);
        let mut services = Vec::new();
        for partition in (0..8).rev() {
            let service = runtime
                .install_test_owned_branch_partition(
                    &domain,
                    &parametrizer,
                    Unit::partition(partition),
                    named("node-1"),
                )
                .service;
            services.push((Unit::partition(partition), service));
        }
        services.sort_by_key(|(unit, _)| *unit);

        let snapshot_units = runtime
            .snapshot_parametrizer_partition_services(&domain)
            .into_iter()
            .map(|(key, _)| key.unit)
            .collect::<Vec<_>>();
        assert_eq!(snapshot_units, expected_units);

        // Stage partitions 0..4 as prior-epoch services and keep partitions 4..8 awaiting
        // activation. Holding partition 0's lock must stall retirement before partition 3 is
        // removed, and holding partition 4's lock must stall activation before partition 7 is
        // activated.
        let keep = services[4..]
            .iter()
            .map(|(_, service)| partition_key(&service.subject))
            .collect::<Vec<_>>();
        runtime.move_stale_partition_services(&domain, &keep);
        for (_, service) in &services[4..] {
            if let Some(owner) = service.owner.lock().await.as_mut() {
                owner.awaiting_activation = true;
            }
        }

        let hold_previous = services[0].1.owner.lock().await;
        let hold_active = services[4].1.owner.lock().await;
        let mut retiring = pin!(runtime.retire_previous_parametrizer_partitions(None));
        assert!(
            nervix_primitives::task::unconstrained(retiring.as_mut())
                .now_or_never()
                .is_none(),
            "retirement waits on partition 0 before advancing to later staged partitions"
        );
        let staged_three = (
            partition_key(&services[3].1.subject),
            services[3].1.subject.epoch,
        );
        assert!(
            runtime
                .inner
                .previous_parametrizer_partitions
                .get(&staged_three)
                .is_some(),
            "partition 3 stays staged while partition 0 holds retirement"
        );
        drop(hold_previous);

        assert!(
            nervix_primitives::task::unconstrained(retiring.as_mut())
                .now_or_never()
                .is_none(),
            "activation waits on partition 4 before advancing to later active partitions"
        );
        assert!(
            runtime
                .inner
                .previous_parametrizer_partitions
                .all()
                .is_empty(),
            "all prior-epoch partitions retired once partition 0 was released"
        );
        let seven_still_waiting = services[7]
            .1
            .owner
            .lock()
            .await
            .as_ref()
            .is_some_and(|owner| owner.awaiting_activation);
        assert!(
            seven_still_waiting,
            "partition 7 stays awaiting activation while partition 4 holds activation"
        );
        drop(hold_active);
        retiring.await;

        for (_, service) in &services[4..] {
            let waiting = service
                .owner
                .lock()
                .await
                .as_ref()
                .is_some_and(|owner| owner.awaiting_activation);
            assert!(!waiting, "every active partition completed activation");
        }
        runtime.clear_parametrizer_partitions(&domain).await;
    }
}
