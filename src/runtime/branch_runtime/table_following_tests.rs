//! Owner tests proving that a parametrized entry point releases every branch its parametrizer's
//! partitions remove, across single and multiple partitions, multiple ingestor instances, partition
//! owner replacement, and handover snapshot restore.
//!
//! Layer: test harness.
//! - **Owns.** Focused unit regressions for parametrized entry-point branch retirement and restore
//!   filtering.
//! - **Depends on.** Production `BranchExecutionRuntime`, `ParametrizerPartitionService`, and the
//!   runtime test fixtures.
//! - **Must not know.** External transport drivers or network serialization.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    AckMode, IngestorName, ModelKind, ModelName, NodeRef, NodeUnitRef, ParametrizerName,
    ParametrizerPartitionEpoch, ParseAsType, PartitionEpochNumber, RelayName,
    ResolvedParametrizerPartitions, Unit,
};
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::{
        parametrizer_partition::TestBranchPartition, test_fixtures::publish_unit_state_identity,
    },
    runtime_ack::{AckOutcome, AckRootTracker, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const GUARD: Duration = Duration::from_secs(20);

/// A route of the ingestor `source`, whose rows a relay delivers to one reader.
struct FollowingRoute {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    fan_in: RelayRuntimeFanIn,
    relay_owner: RelayOwnerTask,
    route: Arc<BranchExecutionRuntime>,
}

impl FollowingRoute {
    /// Starts the route on `runtime` for `owner_kind` and `owner_unit`, which already has the
    /// partitions of `parametrizer`.
    fn start_for_owner(
        runtime: Runtime,
        domain: DomainName,
        parametrizer: ParametrizerName,
        owner_kind: ModelKind,
        owner_unit: Unit,
    ) -> Self {
        let relay = named::<RelayName>("notifications");
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1));
        let fan_in =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            nervix_primitives::sync::Arc::new(AckRootTracker::default()),
        ));
        let relay_owner = runtime
            .spawn_relay_owner_task(&domain, &relay, Unit::SINGLE, services.clone(), None)
            .expect("a whole relay schedules its single unit");
        publish_unit_state_identity(
            &runtime,
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), owner_kind, named::<ModelName>("source")),
                owner_unit,
            ),
        );
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(
                NodeRef::new(owner_kind, named::<ModelName>("source")),
                owner_unit,
            ),
            root_relay: relay.clone(),
            parametrizer: Some(parametrizer.clone()),
            branch_ttl: None,
            branch_max_branches: None,
            relays: [(relay, RelayProcessorRelayTemplate { services })]
                .into_iter()
                .collect(),
            processors: Default::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        let route = BranchExecutionRuntime::new(
            runtime.clone(),
            domain.clone(),
            named::<IngestorName>("source"),
            template,
            Duration::from_millis(5),
        );
        Self {
            runtime,
            domain,
            parametrizer,
            fan_in,
            relay_owner,
            route,
        }
    }

    fn start_for_unit(
        runtime: Runtime,
        domain: DomainName,
        parametrizer: ParametrizerName,
        owner_unit: Unit,
    ) -> Self {
        Self::start_for_owner(
            runtime,
            domain,
            parametrizer,
            ModelKind::Ingestor,
            owner_unit,
        )
    }

    fn start(runtime: Runtime, domain: DomainName, parametrizer: ParametrizerName) -> Self {
        Self::start_for_unit(runtime, domain, parametrizer, Unit::SINGLE)
    }

    /// Hands the route one row of `key` and takes it from the relay.
    async fn deliver(&mut self, key: &BranchKey, user_id: u32) {
        let (acks, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            test_schema(&[("user_id", ParseAsType::U32)]),
            Some(key.clone()),
            test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user_id))]),
            acks.attached(),
        )
        .expect("a one-field row matches its one-field schema");
        self.route
            .sender()
            .send(Box::new(BranchHandOver::counted_apart(batch)))
            .await
            .expect("the route takes input while it runs");
        acks.ack_success();
        let delivered = timeout(GUARD, self.fan_in.recv())
            .await
            .expect("the row arrives")
            .expect("the relay delivers while its owner runs");
        delivered.ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
    }

    /// How many branches the route holds now.
    async fn held(&self) -> usize {
        let checkpoint = timeout(GUARD, self.route.checkpoint())
            .await
            .expect("a running route answers its checkpoint")
            .expect("the route's record has its place");
        crate::runtime::branch_lru_state::decode_branch_lru_snapshot(&checkpoint.payload)
            .expect("the checkpoint holds the route's own encoding")
            .len()
    }

    /// Synchronizes with the route task and returns how many branches it holds. Because the
    /// route's `select!` is biased in favor of parametrizer branch-table changes ahead of
    /// checkpoint requests, any change already published before this call is applied before the
    /// checkpoint answers.
    async fn held_after_settle(&self) -> usize {
        self.held().await
    }

    async fn stop(self) {
        self.route.stop(RouteStop::Finish).await;
        self.relay_owner
            .stop(TaskStopWait::Finish {
                report_after: Duration::from_secs(1),
            })
            .await
            .expect("the relay owner stops");
    }
}

struct OnePartitionFixture {
    runtime: Runtime,
    domain: DomainName,
    parametrizer: ParametrizerName,
    partition: TestBranchPartition,
}

fn acme() -> BranchKey {
    string_branch_key("tenant", "acme").expect("one string field forms a key")
}

fn beta() -> BranchKey {
    string_branch_key("tenant", "beta").expect("one string field forms a key")
}

/// A node with a parametrizer of one partition and acme's branch in it.
fn one_partition() -> OnePartitionFixture {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("test_branch");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme(), 1)],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot::default(),
    );
    OnePartitionFixture {
        runtime,
        domain,
        parametrizer,
        partition,
    }
}

/// Control: one partition whose owner stays. The route lets go of the branch.
#[nervix_primitives::test]
async fn a_route_drops_a_branch_its_one_partition_removed() {
    let fixture = one_partition();
    let mut route = FollowingRoute::start(fixture.runtime, fixture.domain, fixture.parametrizer);
    route.deliver(&acme(), 1).await;
    assert_eq!(
        route.held_after_settle().await,
        1,
        "the route holds acme's branch"
    );
    fixture
        .partition
        .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the route let go of acme's branch"
    );
    route.stop().await;
}

/// One partition whose owner is replaced before it removes the branch, as after a failover or a
/// planned move of the partition.
#[nervix_primitives::test]
async fn a_route_drops_a_branch_that_the_next_owner_of_its_partition_removed() {
    let fixture = one_partition();
    let mut route = FollowingRoute::start(fixture.runtime, fixture.domain, fixture.parametrizer);
    route.deliver(&acme(), 1).await;
    assert_eq!(
        route.held_after_settle().await,
        1,
        "the route holds acme's branch"
    );
    let next = route.runtime.install_test_branch_partition(
        &route.domain,
        &route.parametrizer,
        Unit::SINGLE,
        named("node-2"),
        [(acme(), 1)],
    );
    next.publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route
            .runtime
            .entrypoint_branch_incarnation(&route.domain, &route.parametrizer, &acme())
            .expect("the node has the next owner's table"),
        None,
        "the node's own table no longer names acme"
    );
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the route let go of acme's branch"
    );
    route.stop().await;
}

/// Four partitions whose owners stay.
#[nervix_primitives::test]
async fn a_route_drops_a_branch_that_one_of_four_partitions_removed() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let four = ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(4u16));
    let partitioning = RelayPartitioning::of_partitions(four);
    let home = partitioning
        .unit_of(&Some(acme()))
        .expect("a declared count places every key");
    let mut owner = None;
    for unit in partitioning.units() {
        let mut branches = Vec::new();
        if unit == home {
            branches.push((acme(), 1));
        }
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            unit,
            named("node-1"),
            branches,
        );
        if unit == home {
            owner = Some(partition);
        }
    }
    let owner = owner.expect("one of the four partitions holds acme");
    install_test_domain_revision(
        &runtime,
        &domain,
        test_repartitioning_revision(
            &domain,
            &ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST,
                partitions: four,
                transition: None,
            },
            [],
        ),
        DomainRoutingSnapshot::default(),
    );
    let mut route = FollowingRoute::start(runtime, domain, parametrizer);
    route.deliver(&acme(), 1).await;
    assert_eq!(
        route.held_after_settle().await,
        1,
        "the route holds acme's branch"
    );
    owner.publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route
            .runtime
            .entrypoint_branch_incarnation(&route.domain, &route.parametrizer, &acme())
            .expect("the node has the partition's table"),
        None,
        "the node's own table no longer names acme"
    );
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the route let go of acme's branch"
    );
    route.stop().await;
}

/// An ingestor instance unit (for example `INSTANCES 2`) lets go of a branch removed by a
/// parametrizer partition even when the ingestor unit and partition unit differ.
#[nervix_primitives::test]
async fn a_multi_instance_route_drops_a_branch_its_partition_removed() {
    let fixture = one_partition();
    let mut route = FollowingRoute::start_for_unit(
        fixture.runtime,
        fixture.domain,
        fixture.parametrizer,
        Unit::try_instance(1).expect("instance 1 is a valid execution unit"),
    );
    route.deliver(&acme(), 1).await;
    assert_eq!(
        route.held_after_settle().await,
        1,
        "the instanced route holds acme's branch"
    );
    fixture
        .partition
        .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the instanced route let go of acme's branch"
    );
    route.stop().await;
}

/// Starting a route from a handed-over branch snapshot skips branches that the installed partition
/// table already removed while keeping live branches intact.
#[nervix_primitives::test]
async fn a_restored_route_drops_branches_absent_from_the_installed_partition_table() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("test_branch");
    let partition = runtime.install_test_branch_partition(
        &domain,
        &parametrizer,
        Unit::SINGLE,
        named("node-1"),
        [(acme(), 1), (beta(), 2)],
    );
    install_test_domain_execution(
        &runtime,
        &domain,
        tenant_parametrizer_schedule(),
        DomainRoutingSnapshot::default(),
    );

    let mut first = FollowingRoute::start(runtime.clone(), domain.clone(), parametrizer.clone());
    first.deliver(&acme(), 1).await;
    first.deliver(&beta(), 2).await;
    let _checkpoint = timeout(GUARD, first.route.checkpoint())
        .await
        .expect("the first route checkpoints")
        .expect("the checkpoint persists");
    first.stop().await;

    // Remove acme from the partition table before the successor route restores the snapshot.
    partition.publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);

    let successor = FollowingRoute::start(runtime, domain, parametrizer);
    assert_eq!(
        successor.held().await,
        1,
        "the restored route keeps only beta, not the already-ended acme"
    );
    successor.stop().await;
}

/// Replacing the partition service for a new partition epoch (for example after repartitioning)
/// keeps the route subscribed so removals in the new epoch still release branches.
#[nervix_primitives::test]
async fn a_route_drops_a_branch_after_partition_epoch_replacement() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let two = ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(2u16));
    let two_partitioning = RelayPartitioning::of_partitions(two);
    let home_two = two_partitioning
        .unit_of(&Some(acme()))
        .expect("two partitions place every key");
    for unit in two_partitioning.units() {
        let branches = if unit == home_two {
            vec![(acme(), 1)]
        } else {
            Vec::new()
        };
        runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            unit,
            named("node-1"),
            branches,
        );
    }
    install_test_domain_revision(
        &runtime,
        &domain,
        test_repartitioning_revision(
            &domain,
            &ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST,
                partitions: two,
                transition: None,
            },
            [],
        ),
        DomainRoutingSnapshot::default(),
    );
    let mut route = FollowingRoute::start(runtime.clone(), domain.clone(), parametrizer.clone());
    route.deliver(&acme(), 1).await;
    assert_eq!(route.held_after_settle().await, 1);

    let next_epoch = PartitionEpochNumber::new(nonzero_ext::nonzero!(2u64));
    let four = ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(4u16));
    let four_partitioning = RelayPartitioning::of_partitions(four);
    let home_four = four_partitioning
        .unit_of(&Some(acme()))
        .expect("four partitions place every key");
    let mut next_owner = None;
    for unit in four_partitioning.units() {
        let partition = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &parametrizer,
            unit,
            next_epoch,
            named("node-2"),
        );
        if unit == home_four {
            partition.replace(1, [(acme(), 1)]);
            next_owner = Some(partition);
        } else {
            partition.replace(1, []);
        }
    }
    install_test_domain_revision(
        &runtime,
        &domain,
        test_repartitioning_revision(
            &domain,
            &ParametrizerPartitionEpoch {
                number: next_epoch,
                partitions: four,
                transition: None,
            },
            [],
        ),
        DomainRoutingSnapshot::default(),
    );

    next_owner
        .expect("one of the four new-epoch partitions holds acme")
        .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the route drops acme after epoch replacement"
    );
    route.stop().await;
}

/// A reingestor route feeding a four-partition parametrizer drops ended branches regardless of its
/// own execution unit.
#[nervix_primitives::test]
async fn a_reingestor_route_drops_a_branch_removed_by_one_of_four_partitions() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let parametrizer = named::<ParametrizerName>("by_tenant");
    let four = ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(4u16));
    let partitioning = RelayPartitioning::of_partitions(four);
    let home = partitioning
        .unit_of(&Some(acme()))
        .expect("four partitions place every key");
    let mut owner = None;
    for unit in partitioning.units() {
        let branches = if unit == home {
            vec![(acme(), 1)]
        } else {
            Vec::new()
        };
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            unit,
            named("node-1"),
            branches,
        );
        if unit == home {
            owner = Some(partition);
        }
    }
    install_test_domain_revision(
        &runtime,
        &domain,
        test_repartitioning_revision(
            &domain,
            &ParametrizerPartitionEpoch {
                number: PartitionEpochNumber::FIRST,
                partitions: four,
                transition: None,
            },
            [],
        ),
        DomainRoutingSnapshot::default(),
    );
    let mut route = FollowingRoute::start_for_owner(
        runtime,
        domain,
        parametrizer,
        ModelKind::Reingestor,
        Unit::partition(0),
    );
    route.deliver(&acme(), 1).await;
    assert_eq!(route.held_after_settle().await, 1);
    owner
        .expect("one of the four partitions holds acme")
        .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(
        route.held_after_settle().await,
        0,
        "the reingestor route let go of acme's branch"
    );
    route.stop().await;
}

/// The route updates `nervix_entrypoint_branches` in both Prometheus exposition and `DESCRIBE`
/// output as branches arrive and leave, and withdraws the series when the route stops.
#[nervix_primitives::test]
async fn a_route_tracks_retained_branches_in_prometheus_and_describe_metrics() {
    let fixture = one_partition();
    let runtime = fixture.runtime.clone();
    let domain = fixture.domain.clone();
    let mut route = FollowingRoute::start(fixture.runtime, fixture.domain, fixture.parametrizer);
    route.deliver(&acme(), 1).await;
    assert_eq!(route.held_after_settle().await, 1);

    let described = runtime.inner.metrics.describe_global_target(
        &domain,
        "INGESTOR",
        named::<ModelName>("source"),
    );
    assert!(
        described.iter().any(|line| line
            .contains("nervix_entrypoint_branches relay=notifications retained_branches=1")),
        "expected retained_branches=1 in DESCRIBE output, got: {described:?}"
    );
    let prom = runtime.inner.metrics.prometheus_text();
    assert!(
        prom.contains("nervix_entrypoint_branches{")
            && prom.contains("relay=\"notifications\"")
            && prom.contains("} 1"),
        "expected nervix_entrypoint_branches = 1 in Prometheus output"
    );

    fixture
        .partition
        .publish(2, [(acme(), 1, BranchDecisionKind::Remove)]);
    assert_eq!(route.held_after_settle().await, 0);

    let described_after = runtime.inner.metrics.describe_global_target(
        &domain,
        "INGESTOR",
        named::<ModelName>("source"),
    );
    assert!(
        described_after.iter().any(|line| line
            .contains("nervix_entrypoint_branches relay=notifications retained_branches=0")),
        "expected retained_branches=0 in DESCRIBE output, got: {described_after:?}"
    );

    route.stop().await;
    let described_stopped = runtime.inner.metrics.describe_global_target(
        &domain,
        "INGESTOR",
        named::<ModelName>("source"),
    );
    assert!(
        described_stopped
            .iter()
            .all(|line| !line.contains("nervix_entrypoint_branches")),
        "expected entrypoint branch metric to be removed on stop, got: {described_stopped:?}"
    );
}

/// The parametrizer-wide change feed delivers individual `Removed(key)` notifications without
/// forcing a full rescan under normal churn, and falls back to a single `Rescan` when more
/// removals accumulate than the bounded ring holds.
#[nervix_primitives::test]
async fn parametrizer_branch_changes_delivers_incremental_removals_and_rescan_on_overflow() {
    use nervix_interconnect::BranchDecisionChange;

    use crate::runtime::parametrizer_partition::{
        ParametrizerBranchChange, ParametrizerBranchChanges,
    };

    let feed = ParametrizerBranchChanges::new();
    let mut receiver = feed.subscribe();

    // Non-removal changes (including TTL drains) do not wake subscribers.
    assert!(!feed.announce_publication_removals(&[
        BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(acme())),
            incarnation: 1,
            kind: BranchDecisionKind::Create,
            wasm: nervix_models::BranchWasmStates::none(),
        },
        BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(beta())),
            incarnation: 2,
            kind: BranchDecisionKind::Drain,
            wasm: nervix_models::BranchWasmStates::none(),
        },
    ]));

    // Individual removals and releases arrive incrementally in order.
    assert!(feed.announce_publication_removals(&[
        BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(acme())),
            incarnation: 1,
            kind: BranchDecisionKind::Remove,
            wasm: nervix_models::BranchWasmStates::none(),
        },
        BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(beta())),
            incarnation: 2,
            kind: BranchDecisionKind::Release,
            wasm: nervix_models::BranchWasmStates::none(),
        },
    ]));
    assert_eq!(
        receiver.next_change().await,
        ParametrizerBranchChange::Removed(acme())
    );
    assert_eq!(
        receiver.next_change().await,
        ParametrizerBranchChange::Removed(beta())
    );

    // Overflowing the bounded ring coalesces into one Rescan.
    let overflow = (0..300)
        .map(|index| BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(
                string_branch_key("tenant", &format!("shop-{index}")).expect("valid tenant key"),
            )),
            incarnation: u64::try_from(index + 1).expect("positive incarnation"),
            kind: BranchDecisionKind::Remove,
            wasm: nervix_models::BranchWasmStates::none(),
        })
        .collect::<Vec<_>>();
    assert!(feed.announce_publication_removals(&overflow));
    assert_eq!(
        receiver.next_change().await,
        ParametrizerBranchChange::Rescan
    );

    // After catching up, subsequent removals resume incremental delivery.
    assert!(feed.announce_publication_removals(&[BranchDecisionChange {
        key: BranchKey::to_remote_key(&Some(acme())),
        incarnation: 500,
        kind: BranchDecisionKind::Remove,
        wasm: nervix_models::BranchWasmStates::none(),
    }]));
    assert_eq!(
        receiver.next_change().await,
        ParametrizerBranchChange::Removed(acme())
    );
}
