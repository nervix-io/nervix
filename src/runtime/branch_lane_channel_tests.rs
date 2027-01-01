//! The delivery channels of a branch, once the lanes that publish through them end.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for the relay channels that go with a removed branch once a processor or
//!   entrypoint branch lane is removed, expires or is evicted, and for those that others still use.
//! - **Depends on.** The production branch removal, expiry and eviction paths, the partition that
//!   decides the branches, and the runtime's test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_interconnect::BranchDecisionKind;
use nervix_models::{IngestorName, ParametrizerName, RelayName, Timestamp};
use nervix_primitives::sync::{Arc, StdArc, StdWeak, mpsc};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    branch_runtime::{evict_branches_to_capacity, expire_branches},
    parametrizer_partition::TestBranchPartition,
    processor_unit_steps::{StepDone, UnitSteps, begin_owner_removals, finish_branch_stops},
    relay_part::PartUse,
};

/// The time a branch's last input was accepted at.
fn last_input() -> Timestamp {
    Timestamp::from_unix_nanos(1_000_000_000)
}

/// A time an hour past [`last_input`], well beyond every TTL these tests declare.
fn long_after_last_input() -> Timestamp {
    Timestamp::from_unix_nanos(3_601_000_000_000)
}

/// The branches these tests use, each with the number of the lifetime its partition gave it.
const ACME: (&str, u64) = ("acme", 1);
const GLOBEX: (&str, u64) = ("globex", 2);

fn key_of(tenant: &str) -> Option<BranchKey> {
    string_branch_key("tenant", tenant)
}

/// A domain whose branch lane publishes through one relay, beside another relay that has the same
/// branches and that the lane does not publish through. One partition decides the branches.
struct LaneRelays {
    runtime: Runtime,
    domain: DomainName,
    template: BranchTemplate,
    partition: TestBranchPartition,
    published: Arc<RelayBoundaryServices>,
    sibling: Arc<RelayBoundaryServices>,
}

impl LaneRelays {
    fn new() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let parametrizer = named::<ParametrizerName>("by_tenant");
        let mut branches = Vec::new();
        for (tenant, lifetime) in [ACME, GLOBEX] {
            let key = key_of(tenant).expect("one string field forms a key");
            branches.push((key, lifetime));
        }
        let partition = runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-1"),
            branches,
        );
        let relay = |name: &RelayName| {
            test_services_of(RelayBoundaryFanout::parametrized_with_capacity(
                &runtime,
                &domain,
                &parametrizer,
                name,
                nonzero!(1usize),
            ))
        };
        let published_relay = named::<RelayName>("routed_orders");
        let sibling_relay = named::<RelayName>("unique_orders");
        let published = relay(&published_relay);
        let sibling = relay(&sibling_relay);
        publish_test_relay_routing(
            &runtime,
            &domain,
            [
                (published_relay.clone(), published.clone()),
                (sibling_relay, sibling.clone()),
            ],
        );
        let mut template = junction_branch_template("route_orders", "orders");
        template.parametrizer = Some(parametrizer);
        template.relays.insert(
            published_relay,
            RelayProcessorRelayTemplate {
                services: published.clone(),
            },
        );
        Self {
            runtime,
            domain,
            template,
            partition,
            published,
            sibling,
        }
    }

    /// Lets the partition's removal of `branch` reach this node.
    fn remove(&self, (tenant, lifetime): (&str, u64)) {
        let key = key_of(tenant).expect("one string field forms a key");
        self.partition
            .publish(2, [(key, lifetime, BranchDecisionKind::Remove)]);
    }

    /// The channel through which `branch` publishes into the lane's relay.
    fn published_channel(&self, branch: (&str, u64)) -> StdArc<RelayOutboundSlot> {
        shared_channel(&bound(&self.published, branch))
    }

    /// The channels of `branch` on both relays. Something else publishes for the branch into the
    /// sibling.
    fn channels(&self, branch: (&str, u64)) -> BranchChannels {
        let sibling_producer = bound(&self.sibling, branch);
        BranchChannels {
            published: StdArc::downgrade(&self.published_channel(branch)),
            sibling: StdArc::downgrade(&shared_channel(&sibling_producer)),
            _sibling_producer: sibling_producer,
        }
    }

    async fn entrypoint_branch(&self, (tenant, lifetime): (&str, u64)) -> BranchLaneRuntime {
        self.template
            .instantiate(
                &self.runtime,
                &self.domain,
                key_of(tenant),
                lifetime,
                crate::runtime::BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .expect("the junction template instantiates on the test domain")
    }
}

/// Binds a producer to the part of `relay` that belongs to one lifetime of a branch.
fn bound(relay: &RelayBoundaryServices, (tenant, lifetime): (&str, u64)) -> PartUse {
    relay
        .bind_part(&key_of(tenant), Some(lifetime))
        .expect("the partition is installed here")
}

/// The channel to the relay's owner that every producer of the part's branch on this node shares.
fn shared_channel(producer: &PartUse) -> StdArc<RelayOutboundSlot> {
    let part = producer.part();
    part.ingress(&part.unit().owner_route())
}

struct BranchChannels {
    published: StdWeak<RelayOutboundSlot>,
    sibling: StdWeak<RelayOutboundSlot>,
    _sibling_producer: PartUse,
}

impl BranchChannels {
    fn assert_only_the_published_channel_ended(&self) {
        assert!(
            self.published.upgrade().is_none(),
            "the channel the branch lane publishes through ends with its branch"
        );
        assert!(
            self.sibling.upgrade().is_some(),
            "a relay the branch lane does not publish through keeps its channel for the key"
        );
    }

    fn assert_both_channels_stay(&self) {
        assert!(self.published.upgrade().is_some());
        assert!(self.sibling.upgrade().is_some());
    }
}

/// Runs a processor unit's removal step to its end and applies what it stopped, as the
/// unit's supervisor does.
async fn finish_branch_step(
    context: &ProcessorRuntimeContext,
    template: &Arc<BranchTemplate>,
    instances: &mut ProcessorParts,
    steps: &mut UnitSteps,
) {
    let Some(StepDone::Stopped(stopped)) = steps.next_done().await else {
        panic!("a removal reports the branches it stopped");
    };
    finish_branch_stops(context, template, instances, stopped);
}

/// Keeps the processor's instantiated producer until the production stop path ends its task.
fn processor_branch_task(instance: BranchLaneRuntime) -> ProcessorBranchTask {
    let (commands, mut stop) = mpsc::channel(1);
    let delivery_lifetime = instance.delivery_lifetime.clone();
    let task = nervix_primitives::task::spawn(async move {
        drop(stop.recv().await);
        drop(instance);
    });
    let mut branch = ProcessorBranchTask::of_test_task(commands, task);
    branch.delivery_lifetime = delivery_lifetime;
    branch
}

#[nervix_primitives::test]
async fn a_removed_processor_branch_ends_only_the_channels_it_publishes_through() {
    let lane = LaneRelays::new();
    let removed = key_of("acme");
    let retained = key_of("globex");
    let removed_branch = lane.entrypoint_branch(ACME).await;
    let retained_branch = lane.entrypoint_branch(GLOBEX).await;
    let removed_channels = lane.channels(ACME);
    let retained_channels = lane.channels(GLOBEX);
    let mut instances = ProcessorParts::new(&lane.runtime, &lane.domain, &lane.template);
    instances.restored(
        removed.clone(),
        last_input(),
        1,
        ProcessorBranchSlot::Live(Box::new(processor_branch_task(removed_branch))),
    );
    instances.restored(
        retained.clone(),
        long_after_last_input(),
        2,
        ProcessorBranchSlot::Live(Box::new(processor_branch_task(retained_branch))),
    );

    lane.remove(ACME);
    removed_channels.assert_both_channels_stay();
    let context = ProcessorRuntimeContext::new(lane.runtime.clone(), lane.domain.clone());
    let template = Arc::new(lane.template.clone());
    let mut steps = UnitSteps::new();
    begin_owner_removals(
        &context,
        &template,
        [removed.clone()],
        &mut instances,
        &mut steps,
    );
    finish_branch_step(&context, &template, &mut instances, &mut steps).await;

    assert!(
        !instances.contains_key(&removed),
        "the branch the partition removed leaves"
    );
    assert!(
        instances.contains_key(&retained),
        "the branch the partition kept stays"
    );
    removed_channels.assert_only_the_published_channel_ended();
    retained_channels.assert_both_channels_stay();
}

#[nervix_primitives::test]
async fn an_expiring_entrypoint_branch_ends_only_the_channels_it_publishes_through() {
    let lane = LaneRelays::new();
    let key = key_of("acme");
    let branch = lane.entrypoint_branch(ACME).await;
    let channels = lane.channels(ACME);
    let mut instances = BranchRegistry::new();
    instances.insert_restored(key.clone(), last_input(), 1, branch);

    lane.remove(ACME);
    expire_branches(
        &lane.runtime,
        &lane.domain,
        &named::<IngestorName>("orders_source"),
        &lane.template,
        long_after_last_input(),
        Duration::from_secs(1),
        &mut instances,
    )
    .await;

    assert!(!instances.contains_key(&key), "the idle branch leaves");
    channels.assert_only_the_published_channel_ended();
}

/// The channel is the branch's. It goes on in its sequence while producers come and go, and the
/// branch's next lifetime opens a fresh one.
#[nervix_primitives::test]
async fn a_branchs_channel_outlives_its_producers_and_ends_with_the_branch() {
    let lane = LaneRelays::new();
    let key = key_of("acme");
    let idle = lane.entrypoint_branch(ACME).await;
    let active = lane.entrypoint_branch(ACME).await;
    let first_delivery = lane.published_channel(ACME).next_delivery();
    let mut instances = BranchRegistry::new();
    instances.insert_restored(key.clone(), last_input(), 1, idle);

    expire_branches(
        &lane.runtime,
        &lane.domain,
        &named::<IngestorName>("idle_source"),
        &lane.template,
        long_after_last_input(),
        Duration::from_secs(1),
        &mut instances,
    )
    .await;

    assert!(!instances.contains_key(&key), "the idle branch leaves");
    let second_delivery = lane.published_channel(ACME).next_delivery();
    assert_eq!(
        second_delivery.channel_incarnation, first_delivery.channel_incarnation,
        "another producer still publishes through the branch's channel"
    );
    assert_eq!(second_delivery.sequence, first_delivery.sequence + 1);

    active.into_inner().evict().await;
    let rebound = lane.entrypoint_branch(ACME).await;
    let third_delivery = lane.published_channel(ACME).next_delivery();
    assert_eq!(
        third_delivery.channel_incarnation, first_delivery.channel_incarnation,
        "a producer that comes later goes on with the channel of its branch"
    );
    assert_eq!(third_delivery.sequence, second_delivery.sequence + 1);

    lane.remove(ACME);
    rebound.into_inner().evict().await;
    let key = key.expect("one string field forms a key");
    lane.partition
        .publish(3, [(key, 3, BranchDecisionKind::Create)]);
    let returned = lane.entrypoint_branch(("acme", 3)).await;
    let reopened = lane.published_channel(("acme", 3)).next_delivery();
    assert!(reopened.channel_incarnation > third_delivery.channel_incarnation);
    assert_eq!(reopened.sequence, 0);
    drop(returned);
}

#[nervix_primitives::test]
async fn an_evicted_entrypoint_branch_ends_only_the_channels_it_publishes_through() {
    let lane = LaneRelays::new();
    let evicted = key_of("acme");
    let evicted_branch = lane.entrypoint_branch(ACME).await;
    let retained_branch = lane.entrypoint_branch(GLOBEX).await;
    let evicted_channels = lane.channels(ACME);
    let retained_channels = lane.channels(GLOBEX);
    let mut instances = BranchRegistry::new();
    instances.insert_restored(evicted.clone(), last_input(), 1, evicted_branch);
    instances.insert_restored(
        key_of("globex"),
        long_after_last_input(),
        2,
        retained_branch,
    );

    lane.remove(ACME);
    evict_branches_to_capacity(
        &lane.runtime,
        &lane.domain,
        &named::<IngestorName>("orders_source"),
        &lane.template,
        nonzero!(1usize),
        &mut instances,
    )
    .await;

    assert!(
        !instances.contains_key(&evicted),
        "the branch that took input longest ago leaves"
    );
    assert!(
        instances.contains_key(&key_of("globex")),
        "the branch that took input last stays"
    );
    evicted_channels.assert_only_the_published_channel_ended();
    retained_channels.assert_both_channels_stay();
}

/// One fresh diagnostic process installs its detector before any tracked lock exists, then ends
/// processor branches through their removal and entrypoint branches through expiry and eviction,
/// which stop each
/// processor branch task under its tracked task guard.
#[cfg(feature = "deloxide")]
#[test]
fn deloxide_branch_lane_channel_retirement() {
    use meticulous::ResultExt as _;

    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("the branch lane diagnostic process starts its detector once");
    a_removed_processor_branch_ends_only_the_channels_it_publishes_through();
    an_expiring_entrypoint_branch_ends_only_the_channels_it_publishes_through();
    a_branchs_channel_outlives_its_producers_and_ends_with_the_branch();
    an_evicted_entrypoint_branch_ends_only_the_channels_it_publishes_through();
}
