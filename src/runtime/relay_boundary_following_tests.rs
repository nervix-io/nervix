//! A relay owner following the parametrizer partition's branch table.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The relay owner's parts and channels as the partition's table removes, re-creates
//!   or cannot yet name a branch, what the owner says to sessions on other nodes behind the last
//!   rows of a branch, and the owner's subscription when the partition's service is replaced.
//! - **Depends on.** The production relay owner, the branch table test partition, two nodes of one
//!   cluster and the shared relay test helpers.
//! - **Must not know.** How a publication crosses nodes, materialized rows or metric labels.

use super::*;
use crate::runtime::parametrizer_partition::followed_nodes_tests::{LOCAL, TwoNodes};

fn tenant(name: &str) -> BranchKey {
    string_branch_key("tenant", name).expect("one string field forms a concrete key")
}

/// A relay owner of `relay` that follows `by_tenant`'s partition, holding no part yet, and what
/// gives it orders.
fn following_owner(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &RelayName,
) -> (RelayOwnerBranchState, watch::Sender<RelayOwnerOrder>) {
    let (ordering, orders) = watch::channel(RelayOwnerOrder::Serve);
    let (_, tenure) = watch::channel(UnitTenure::Stays);
    let branches = RelayOwnerBranchState {
        instances: HashMap::default(),
        global_metrics: runtime.inner.metrics.resolve_relay_metrics(
            domain,
            relay,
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
    (branches, ordering)
}

fn holds_part(
    runtime: &Runtime,
    domain: &DomainName,
    relay: &RelayName,
    branches: &mut RelayOwnerBranchState,
    key: &BranchKey,
) -> bool {
    matches!(
        runtime.follow_relay_owner_branch(domain, relay, Unit::SINGLE, branches, key),
        RelayOwnerBatchBranch::Held(_)
    )
}

/// A node that cannot read the partition's table keeps every part: only the table can remove a
/// branch, so an unreadable one authorizes no removal.
#[nervix_primitives::test]
async fn a_relay_owner_keeps_its_parts_while_its_partition_table_cannot_be_read() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let services = test_relay_boundary_services();
    let (mut branches, _stop) = following_owner(&runtime, &domain, &relay);

    assert!(holds_part(
        &runtime,
        &domain,
        &relay,
        &mut branches,
        &tenant("acme")
    ));
    branches.follow_partition(&runtime, &domain, &relay, Unit::SINGLE, &services);

    assert!(
        branches.instances.contains_key(&tenant("acme")),
        "a table this node cannot read authorizes no removal"
    );
}

/// A part made before the node's table arrived follows the incarnation the table then holds, and
/// ends when the partition removes that branch and creates acme anew, while beta's part and
/// channels stay.
#[nervix_primitives::test]
async fn a_part_made_before_the_table_follows_its_incarnation_and_ends_with_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let services = test_relay_boundary_services();
    let partition = runtime.install_test_branch_partition_without_table(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
    );
    let (mut branches, _stop) = following_owner(&runtime, &domain, &relay);
    let acme_route = services.outbound_slot(
        &named("node-2"),
        &relay,
        RelayPayloadKind::Routed,
        &Some(tenant("acme")),
        Unit::SINGLE,
    );
    let beta_route = services.outbound_slot(
        &named("node-2"),
        &relay,
        RelayPayloadKind::Routed,
        &Some(tenant("beta")),
        Unit::SINGLE,
    );

    assert!(holds_part(
        &runtime,
        &domain,
        &relay,
        &mut branches,
        &tenant("acme")
    ));
    partition.replace(1, [(tenant("acme"), 1), (tenant("beta"), 2)]);
    assert!(holds_part(
        &runtime,
        &domain,
        &relay,
        &mut branches,
        &tenant("beta")
    ));
    branches.follow_partition(&runtime, &domain, &relay, Unit::SINGLE, &services);
    assert!(
        branches
            .instances
            .get(&tenant("acme"))
            .is_some_and(|part| part.incarnation == Some(1)),
        "a part made before the table follows the incarnation the table holds"
    );

    partition.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    partition.publish(3, [(tenant("acme"), 3, BranchDecisionKind::Create)]);
    branches.follow_partition(&runtime, &domain, &relay, Unit::SINGLE, &services);

    assert!(
        !branches.instances.contains_key(&tenant("acme")),
        "the part of a removed incarnation ends, though the table holds acme anew"
    );
    assert!(
        acme_route.cancellation().is_cancelled(),
        "the removed incarnation's channels on the node end with its part"
    );
    assert!(branches.instances.contains_key(&tenant("beta")));
    assert!(
        !beta_route.cancellation().is_cancelled(),
        "another branch keeps its channels"
    );
}

/// A batch of a branch the table no longer holds is still delivered, as a removed branch's
/// buffered batches are, makes no part, and ends the channels its delivery bound on the node.
#[nervix_primitives::test]
async fn a_batch_of_a_removed_branch_is_delivered_and_ends_its_channels() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("orders");
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [(tenant("beta"), 1)],
    );
    let services = test_relay_boundary_services();
    let acme = Some(tenant("acme"));
    let route = services.outbound_slot(
        &named("node-2"),
        &relay,
        RelayPayloadKind::Routed,
        &acme,
        Unit::SINGLE,
    );
    let mut fanned_out = services.subscription_receiver();
    let (mut branches, _stop) = following_owner(&runtime, &domain, &relay);
    let batch = RelayRecordBatch::single(
        test_schema(&[]),
        acme.clone(),
        test_runtime_row([]),
        AckSet::empty(),
    )
    .expect("the batch builds");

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
        .expect("the owner delivers a removed branch's batch");

    let delivered = timeout(Duration::from_secs(5), fanned_out.recv())
        .await
        .expect("the batch reaches the relay's subscribers")
        .expect("the subscription stays open");
    assert_eq!(delivered.key, acme);
    assert!(
        !branches.instances.contains_key(&tenant("acme")),
        "a batch of a removed branch makes no part"
    );
    assert!(
        route.cancellation().is_cancelled(),
        "the channels the delivery bound end with it"
    );
}

/// Rows can still be on their way to a session on another node when their branch begins to drain.
/// That node has none of them yet when the partition's owner tells it of the drain, and a `BLOCKING`
/// session that stopped reading would hold the relay back with them for good. So the relay's owner
/// says it too, once the rows are there.
#[nervix_primitives::test]
async fn a_relay_owner_tells_a_session_elsewhere_that_the_branch_of_its_rows_ends() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL]).await;
    nodes.read_events_elsewhere().await;
    let mut session = nodes.elsewhere.events().subscription_receiver();
    let acme = tenant("acme");
    let accepted_at = Timestamp::from_unix_nanos(1);
    let incarnation = nodes.owning.place("acme", accepted_at).await;
    let record = nodes
        .owning
        .take_input("acme")
        .expect("the owner's node has the partition's table")
        .expect("the branch lives");
    let mut acks = AckSet::empty();
    acks.hold(record);
    let batch = RelayRecordBatch::single(
        test_schema(&[("tenant", ParseAsType::String)]),
        Some(acme.clone()),
        test_runtime_row([(
            "tenant".to_string(),
            RuntimeValue::String("acme".to_string()),
        )]),
        acks,
    )
    .expect("one row of the relay's schema forms a batch");
    nodes.owning.partition().publish(
        incarnation + 1,
        [(acme, incarnation, BranchDecisionKind::Drain)],
    );
    let runtime = &nodes.owning.runtime;
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        Vec::new(),
        Some(nodes.owning.dispatcher()),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    let (mut branches, _stop) = following_owner(runtime, &domain, &relay);
    branches.parametrizer = Some(named("by_events"));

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
        .expect("the session has room for the rows");

    let rows = timeout(Duration::from_secs(30), session.recv())
        .await
        .expect("the rows reach the session's node")
        .expect("the relay there keeps the session's channel open");
    timeout(Duration::from_secs(30), rows.branch_drains())
        .await
        .expect("the session hears that the branch of its rows takes nothing new any more");
}

/// A schedule change can replace the partition's service while the relay owner keeps running. The
/// owner then wakes as on a change and follows the service that replaced it.
#[nervix_primitives::test]
async fn a_relay_owner_follows_the_partition_service_that_replaces_its_own() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let replaced = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(tenant("acme"), 1)],
    );
    let mut changes = runtime.branch_partition_changes(&domain, &parametrizer, Unit::SINGLE);
    assert!(
        changes.is_some(),
        "the installed partition publishes changes"
    );
    let replacement = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-2"),
        [(tenant("acme"), 1)],
    );
    drop(replaced);

    timeout(
        Duration::from_secs(5),
        until_branch_partition_change(
            &runtime,
            &domain,
            Some(&parametrizer),
            Unit::SINGLE,
            &mut changes,
        ),
    )
    .await
    .expect("the replaced service's end wakes its follower");
    replacement.publish(2, [(tenant("acme"), 1, BranchDecisionKind::Remove)]);
    timeout(
        Duration::from_secs(5),
        until_branch_partition_change(
            &runtime,
            &domain,
            Some(&parametrizer),
            Unit::SINGLE,
            &mut changes,
        ),
    )
    .await
    .expect("the follower now wakes on the replacement's publications");
}
