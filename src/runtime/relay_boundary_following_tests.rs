//! A relay's parts as their parametrizer partition's table creates, removes or cannot yet name the
//! branches they belong to.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Which part a sender is bound to, what becomes of a part whose branch ended, the
//!   batches of branches nothing is left of, and what a relay's owner says to sessions on other
//!   nodes behind the last rows of a draining branch.
//! - **Depends on.** The production relay boundary, the branch table test partition, two nodes of
//!   one cluster and the shared relay test helpers.
//! - **Must not know.** How a publication crosses nodes, materialized rows or metric labels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::runtime::{
    parametrizer_partition::{
        TestBranchPartition,
        followed_nodes_tests::{LOCAL, TwoNodes},
    },
    relay_part::PartUse,
};

pub(in crate::runtime::relay_boundary) fn concrete(name: &str) -> BranchKey {
    tenant(name).expect("one string field forms a concrete key")
}

pub(in crate::runtime::relay_boundary) fn tenant(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

fn batch_of(name: &str, value: i64) -> RelayRecordBatch {
    valued_batch(tenant(name), value, AckSet::empty())
}

/// Two relays of one domain, whose branches `by_tenant`'s partition decides.
pub(in crate::runtime::relay_boundary) struct TenantRelays {
    runtime: Runtime,
    domain: DomainName,
    pub(in crate::runtime::relay_boundary) orders: Arc<RelayBoundaryServices>,
    invoices: Arc<RelayBoundaryServices>,
    pub(in crate::runtime::relay_boundary) partition: TestBranchPartition,
}

impl TenantRelays {
    /// Follows a table that holds `branches`, each with the number of its lifetime.
    pub(in crate::runtime::relay_boundary) fn following(
        branches: impl IntoIterator<Item = (&'static str, u64)>,
    ) -> Self {
        let relays = Self::without_table();
        relays.partition.replace(
            1,
            branches
                .into_iter()
                .map(|(name, incarnation)| (concrete(name), incarnation)),
        );
        relays
    }

    /// Follows a table that has not reached this node.
    fn without_table() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let partition = runtime.install_test_branch_partition_without_table(
            &domain,
            &followed_parametrizer(),
            Unit::SINGLE,
            named("node-1"),
        );
        let relay = |name: &str| {
            test_services_of(RelayBoundaryFanout::parametrized_with_capacity(
                &runtime,
                &domain,
                &followed_parametrizer(),
                &named(name),
                NonZeroUsize::MIN,
            ))
        };
        let orders = relay("orders");
        let invoices = relay("invoices");
        Self {
            runtime,
            domain,
            orders,
            invoices,
            partition,
        }
    }

    /// Sends `batch` into `orders`, from a sender that knows no lifetime of its branch.
    pub(in crate::runtime::relay_boundary) async fn send(
        &self,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        self.runtime
            .ingest_stream_boundary_message(&self.domain, &named("orders"), &self.orders, batch)
            .await
    }

    /// Whether this node has anything of the branch `name`.
    pub(in crate::runtime::relay_boundary) fn has_branch(&self, name: &str) -> bool {
        self.partition
            .service
            .view
            .load()
            .parts(&concrete(name))
            .is_some()
    }
}

/// Binds to the part of `relay` that belongs to the branch `name`, in the lifetime a sender names or
/// in the one this node knows.
pub(in crate::runtime::relay_boundary) fn bound(
    relay: &RelayBoundaryServices,
    name: &str,
    incarnation: Option<u64>,
) -> PartUse {
    relay
        .bind_part(&tenant(name), incarnation)
        .expect("the partition is installed here")
}

/// A removed branch's part of a relay stays while something uses it, and whoever still has a batch
/// of the branch meets it. It goes with its last use. The branch's part of another relay and the
/// partition's other branch are none of its business.
#[nervix_primitives::test]
async fn a_removed_branchs_part_goes_with_its_last_use() {
    let relays = TenantRelays::following([("acme", 1), ("globex", 2)]);
    let orders_of_acme = bound(&relays.orders, "acme", None);
    let invoices_of_acme = bound(&relays.invoices, "acme", None);
    let orders_of_globex = bound(&relays.orders, "globex", None);

    relays
        .partition
        .publish(2, [(concrete("acme"), 1, BranchDecisionKind::Remove)]);

    for incarnation in [Some(1), None] {
        assert!(
            bound(&relays.orders, "acme", incarnation)
                .part()
                .same(orders_of_acme.part()),
            "a batch of the removed branch meets what its senders left there"
        );
    }
    drop(orders_of_acme);
    assert!(
        bound(&relays.invoices, "acme", None)
            .part()
            .same(invoices_of_acme.part()),
        "another relay's part of the branch is still in use"
    );
    drop(invoices_of_acme);
    assert!(
        !relays.has_branch("acme"),
        "nothing of a removed branch stays once nothing uses it"
    );
    assert!(
        bound(&relays.orders, "globex", None)
            .part()
            .same(orders_of_globex.part())
    );
}

/// A batch of a removed branch still reaches the relay's readers and its sessions, while something of
/// the branch is here and when nothing is. It makes no branch.
#[nervix_primitives::test]
async fn a_removed_branchs_batches_are_still_delivered() {
    let relays = TenantRelays::following([("acme", 1)]);
    let mut reader = relays
        .orders
        .fanout
        .register_reader(&test_reader("reader"), AckMode::Attached);
    let mut session = relays.orders.subscription_receiver();
    let producer = bound(&relays.orders, "acme", None);
    relays
        .partition
        .publish(2, [(concrete("acme"), 1, BranchDecisionKind::Remove)]);

    let mut producer = Some(producer);
    for value in 1..=2 {
        relays
            .send(&batch_of("acme", value))
            .await
            .expect("a removed branch's batch is taken");
        let read = reader.recv().await.expect("the relay keeps its reader");
        assert_eq!((read.key.clone(), value_of(&read)), (tenant("acme"), value));
        let shown = timeout(Duration::from_secs(5), session.recv())
            .await
            .expect("the session gets the batch")
            .expect("the subscription stays open");
        assert_eq!(value_of(&shown), value);
        assert_eq!(relays.has_branch("acme"), producer.is_some());
        // The second batch comes when nothing of the branch is left.
        drop(producer.take());
        assert!(!relays.has_branch("acme"));
    }
}

/// The batches of branches nothing is left of share one part of the relay, whichever branch each one
/// had. It exists only while such a batch is under way.
#[nervix_primitives::test]
async fn batches_whose_branches_are_gone_share_one_part() {
    let relays = TenantRelays::following([("acme", 1)]);
    let of_beta = bound(&relays.orders, "beta", None);
    let of_gamma = bound(&relays.orders, "gamma", None);
    let shared = of_beta.part().clone();

    assert!(of_gamma.part().same(&shared));
    assert_eq!((shared.key(), shared.incarnation()), (None, None));
    assert!(!bound(&relays.orders, "acme", None).part().same(&shared));
    drop(of_beta);
    assert!(bound(&relays.orders, "beta", None).part().same(&shared));
    drop(of_gamma);
    assert!(!bound(&relays.orders, "beta", None).part().same(&shared));
    assert!(!relays.has_branch("beta") && !relays.has_branch("gamma"));
}

/// A batch another node sends can arrive before the partition's table. Its part is the branch's own
/// once the table names the lifetime the sender named, and ends with that lifetime.
#[nervix_primitives::test]
async fn a_part_made_before_the_table_arrives_belongs_to_the_branch_it_names() {
    let relays = TenantRelays::without_table();
    let early = bound(&relays.orders, "acme", Some(4));
    let part = early.part().clone();
    assert!(
        bound(&relays.orders, "acme", None).part().same(&part),
        "a table this node cannot read removes nothing"
    );

    relays.partition.replace(4, [(concrete("acme"), 4)]);
    drop(early);
    let later = bound(&relays.orders, "acme", None);
    assert!(
        later.part().same(&part),
        "the branch goes on, so its part stays while nothing uses it"
    );
    assert_eq!(part.incarnation(), Some(4));
    drop(later);

    relays
        .partition
        .publish(5, [(concrete("acme"), 4, BranchDecisionKind::Remove)]);
    assert!(!relays.has_branch("acme"));
}

/// A key that comes back after its branch ended has a new branch, with a part of its own that waits
/// for nothing of the former one. Whoever names a lifetime meets that lifetime's part, a batch under
/// way for the former branch goes on, and the readers read the former branch's batch first.
#[nervix_primitives::test]
async fn a_key_that_returns_has_a_part_of_its_own() {
    let relays = TenantRelays::following([("acme", 1)]);
    let mut reader = relays
        .orders
        .fanout
        .register_reader(&test_reader("reader"), AckMode::Attached);
    // The owner of `invoices` runs on another node, which each branch's batches reach along a way of
    // their own.
    relays.invoices.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-2")),
        RouteChange::Planned,
    );
    let route = relays
        .invoices
        .unit(Unit::SINGLE)
        .expect("a parametrizer without partitions has one unit")
        .owner_route();
    let former = bound(&relays.orders, "acme", None);
    let former_invoices = bound(&relays.invoices, "acme", None);
    let former_way = former_invoices.part().ingress(&route);
    relays
        .send(&batch_of("acme", 1))
        .await
        .expect("the branch has room for one batch");

    relays
        .partition
        .publish(2, [(concrete("acme"), 1, BranchDecisionKind::Remove)]);
    relays
        .partition
        .publish(3, [(concrete("acme"), 3, BranchDecisionKind::Create)]);

    let next = bound(&relays.orders, "acme", None);
    assert_eq!(next.part().incarnation(), Some(3));
    assert!(!next.part().same(former.part()));
    assert!(
        bound(&relays.orders, "acme", Some(1))
            .part()
            .same(former.part())
    );
    let next_way = bound(&relays.invoices, "acme", None).part().ingress(&route);
    assert!(!StdArc::ptr_eq(&former_way, &next_way));
    assert!(!former_way.cancellation().is_cancelled());

    timeout(Duration::from_secs(5), relays.send(&batch_of("acme", 2)))
        .await
        .expect("the former branch's batch holds only its own place")
        .expect("the new branch has room for one batch");
    for expected in 1..=2 {
        let read = reader.recv().await.expect("the relay keeps its reader");
        assert_eq!(value_of(&read), expected);
    }
}

/// Only its partition says which branch a batch belongs to. A node that does not hold the partition,
/// and a batch without a key, get no part of a parametrized relay.
#[nervix_primitives::test]
async fn a_relay_binds_no_batch_without_its_partition_or_a_key() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let services = test_services_of(RelayBoundaryFanout::parametrized_with_capacity(
        &runtime,
        &domain,
        &followed_parametrizer(),
        &named("orders"),
        NonZeroUsize::MIN,
    ));
    let refused = |key: &Option<BranchKey>| match services.bind_part(key, None) {
        Ok(_) => panic!("the relay has no part for the batch"),
        Err(refusal) => matches!(refusal.current_context(), RelayRefusal::Branch),
    };

    assert!(refused(&tenant("acme")));
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &followed_parametrizer(),
        Unit::SINGLE,
        named("node-1"),
        [(concrete("acme"), 1)],
    );
    assert!(refused(&None));
    assert_eq!(bound(&services, "acme", None).part().incarnation(), Some(1));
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
    let acme = concrete("acme");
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
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::parametrized_with_capacity(
            runtime,
            &domain,
            &named("by_events"),
            &relay,
            NonZeroUsize::MIN,
        ),
        &RemoteRuntimeConsumers::default(),
        Some(nodes.owning.dispatcher()),
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named(LOCAL)),
        RouteChange::Planned,
    );

    runtime
        .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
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
