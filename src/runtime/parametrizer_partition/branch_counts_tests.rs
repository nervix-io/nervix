//! What a node answers when it is asked how many branches its partitions hold.
//!
//! Layer: test harness.
//! - **Owns.** The claims that a node counts the branches of exactly the partitions it owns in the
//!   domain it is asked about, in each epoch it owns them in, and that a branch counts until it ends
//!   or another partition has taken it over.
//! - **Depends on.** The production owners, their tables and the services installed on one node.
//! - **Must not know.** How the question reaches the node, or how a description shows the counts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::PartitionBranchCount;
use nonzero_ext::nonzero;

use super::{
    tests::{at, tenant},
    *,
};
use crate::runtime::test_fixtures::named;

/// The epoch that the first change of a partition count begins.
const SECOND_EPOCH: PartitionEpochNumber = PartitionEpochNumber::new(nonzero!(2u64));

fn count_of(unit: Unit, epoch: PartitionEpochNumber, branches: u64) -> PartitionBranchCount {
    PartitionBranchCount {
        parametrizer: named("by_tenant"),
        unit,
        epoch,
        branches,
    }
}

#[nervix_primitives::test]
async fn a_node_counts_the_branches_of_the_partitions_it_owns_in_the_domain() {
    let runtime = Runtime::default();
    let shop: DomainName = named("shop");
    let by_tenant: ParametrizerName = named("by_tenant");
    let here: ClusterNodeName = named("node-1");
    let first = Unit::partition(0);
    let second = Unit::partition(1);
    let owned = runtime.install_test_owned_branch_partition(&shop, &by_tenant, first, here.clone());
    owned.place(&tenant("acme"), at(1)).await;
    owned.place(&tenant("beta"), at(2)).await;
    // A record of a branch that lives makes no other one.
    owned.place(&tenant("acme"), at(3)).await;
    runtime.install_test_owned_branch_partition(&shop, &by_tenant, second, here.clone());
    runtime.install_test_branch_partition(
        &shop,
        &by_tenant,
        Unit::partition(2),
        named("node-2"),
        [(tenant("gamma"), 1)],
    );
    let elsewhere: DomainName = named("warehouse");
    let other = runtime.install_test_owned_branch_partition(&elsewhere, &by_tenant, first, here);
    other.place(&tenant("delta"), at(1)).await;

    assert_eq!(
        runtime.owned_branch_counts(&shop).await,
        [
            count_of(first, PartitionEpochNumber::FIRST, 2),
            count_of(second, PartitionEpochNumber::FIRST, 0),
        ]
    );
}

#[nervix_primitives::test]
async fn a_partition_that_changes_over_to_another_epoch_is_counted_in_both() {
    let runtime = Runtime::default();
    let shop: DomainName = named("shop");
    let by_tenant: ParametrizerName = named("by_tenant");
    let here: ClusterNodeName = named("node-1");
    let unit = Unit::partition(0);
    let former = runtime.install_test_owned_branch_partition(&shop, &by_tenant, unit, here.clone());
    former.place(&tenant("acme"), at(1)).await;
    runtime.set_partition_service_aside(&partition_key(&former.service.subject));
    let next = runtime.install_test_owned_branch_partition_of_epoch(
        &shop,
        &by_tenant,
        unit,
        SECOND_EPOCH,
        here,
    );
    next.place(&tenant("acme"), at(1)).await;
    next.place(&tenant("beta"), at(2)).await;

    assert_eq!(
        runtime.owned_branch_counts(&shop).await,
        [
            count_of(unit, PartitionEpochNumber::FIRST, 1),
            count_of(unit, SECOND_EPOCH, 2),
        ]
    );
}

#[test]
fn a_branch_counts_until_it_ends_or_goes_to_another_partition() {
    let mut table = test_fixtures::test_table(
        1,
        [
            (tenant("acme"), 1),
            (tenant("beta"), 2),
            (tenant("gamma"), 3),
        ],
    );
    assert_eq!(table.held(), 3);
    table.drain_for_expiry(&tenant("acme"));
    assert_eq!(table.held(), 3, "a draining branch still holds its work");
    table.release(&tenant("beta"));
    assert_eq!(table.held(), 2, "the partition that took it over counts it");
    table.remove(&tenant("beta"));
    assert_eq!(table.held(), 2);
    table.remove(&tenant("acme"));
    assert_eq!(table.held(), 1);
}
