//! When a unit offers the keys it holds, and to which partition.

use std::{num::NonZeroU16, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::EpochLifetimes;
use nervix_models::{
    ModelKind, ModelName, NodeUnitRef, ParametrizerPartitionEpoch, PartitionEpochNumber,
    ResolvedParametrizerPartitions,
};
use nervix_primitives::{sync::mpsc, task::spawn, time::timeout};

use super::{super::partition_holdings::HoldingsTracker, *};
use crate::runtime::{
    DomainRoutingSnapshot, RelayPartitioning,
    processor_partition_moves::ProcessorBranchSlot,
    test_fixtures::{
        attach_loopback_cluster, domain, inherited_tenant_key, install_test_domain_revision,
        install_unpaced_test_domain, named, place_test_units, scheduled_unit,
        test_repartitioning_revision,
    },
};

const TTL: Duration = Duration::from_secs(10);

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_unix_nanos(seconds * 1_000_000_000)
}

/// A key nobody uses expires where it lies: the unit offers nothing within one `TTL` of its first
/// scan, nor after the scan that finds the `TTL` over, because the idle keys leave until the next.
#[test]
fn a_unit_offers_only_after_its_idle_keys_had_the_time_to_expire() {
    let mut idle = IdleKeys::Expiring { since: None };
    assert!(!idle.scanned(at(100), Some(TTL)));
    assert!(!idle.scanned(at(109), Some(TTL)));
    assert!(!idle.scanned(at(110), Some(TTL)));
    assert!(idle.scanned(at(111), Some(TTL)));
    assert!(idle.scanned(at(112), Some(TTL)));
}

/// Time that ran backwards since the first scan proves no key idle.
#[test]
fn a_clock_behind_the_first_scan_delays_the_offers() {
    let mut idle = IdleKeys::Expiring { since: None };
    assert!(!idle.scanned(at(100), Some(TTL)));
    assert!(!idle.scanned(at(50), Some(TTL)));
    assert!(!idle.scanned(at(70), Some(TTL)));
    assert!(!idle.scanned(at(110), Some(TTL)));
    assert!(idle.scanned(at(111), Some(TTL)));
}

/// A partition took over the branch whose state this unit still has. The unit's own partition then
/// began the key anew for an older record, so both tables name the key. The lifetime of the branch
/// tells the unit's loop which of the two goes on with it, and the unit offers the branch there.
#[nervix_primitives::test]
async fn a_held_branch_is_offered_to_the_partition_that_took_it_over() {
    /// The partition the topic's older records of the key still arrive in.
    const FORMER: u32 = 1;
    /// The partition its newer records arrive in.
    const CURRENT: u32 = 5;
    /// The lifetime of the branch the unit holds.
    const HELD: u64 = 1;
    let node = named::<nervix_models::ClusterNodeName>("node-1");
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &node).await;
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let inherited = |count: u16| {
        ResolvedParametrizerPartitions::Inherited(
            NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
        )
    };
    let grown = ParametrizerPartitionEpoch::changed(None, inherited(4), inherited(8));
    let entity = NodeRef::new(
        ModelKind::Deduplicator,
        named::<ModelName>("distinct_orders"),
    );
    let mut revision = test_repartitioning_revision(&domain, &grown, []);
    let units = || (0..8).map(Unit::partition);
    place_test_units(&mut revision, &entity, units(), &node);
    install_test_domain_revision(
        &runtime,
        &domain,
        revision,
        DomainRoutingSnapshot::default(),
    );
    let transition = UnitPartitionTransition {
        parametrizer: named("by_tenant"),
        epoch: grown.number,
        current: RelayPartitioning::of_partitions(inherited(8)),
        previous: RelayPartitioning::of_partitions(inherited(4)),
        unit: Unit::partition(FORMER),
    };
    let begun_anew = EpochLifetimes::of(grown.number).first();
    let mut lifetimes = BTreeMap::from([
        (Unit::partition(FORMER), begun_anew),
        (Unit::partition(CURRENT), HELD),
    ]);
    for (partition, unit) in (0..8).zip(units()) {
        let table = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &transition.parametrizer,
            unit,
            transition.epoch,
            node.clone(),
        );
        let named_here = lifetimes.remove(&unit).map(|lifetime| {
            (
                inherited_tenant_key("acme", partition, transition.epoch),
                lifetime,
            )
        });
        table.replace(1, named_here);
    }
    let held = inherited_tenant_key("acme", FORMER, PartitionEpochNumber::FIRST);
    let _holdings = HoldingsTracker::begin(
        &runtime,
        DomainNodeUnitRef::new(entity.clone().in_domain(&domain), transition.unit),
        &transition,
        [Some(held.clone())],
    );
    let mut instances = ProcessorBranches::new();
    // Which branch the unit holds, and not whether it runs, decides where it is offered.
    drop(instances.insert_restored(Some(held), at(1), HELD, ProcessorBranchSlot::Changing));

    // Either unit answers that it takes no key now, and tells the test that it was asked.
    let (asked, mut offers) = mpsc::channel(8);
    let (question, mut questions) = mpsc::channel(1);
    let loop_runtime = runtime.clone();
    let loop_domain = domain.clone();
    let loop_transition = transition.clone();
    let answers_questions = spawn(async move {
        while let Some(read) = questions.recv().await {
            let ProcessorUnitRead::PartitionOfBranch(question) = read else {
                panic!("an offer only asks which partition goes on with a branch");
            };
            question.answer(&loop_runtime, &loop_domain, &loop_transition, &instances);
        }
    });
    for unit in [transition.unit, Unit::partition(CURRENT)] {
        let (commands, mut received) = mpsc::channel(1);
        let asked = asked.clone();
        let answering = spawn(async move {
            while let Some(command) = received.recv().await {
                let ProcessorNodeCommand::PartitionOffer(offer) = command else {
                    panic!("a unit that holds a key only offers it here");
                };
                asked
                    .send((unit, offer.key))
                    .await
                    .assured("the test reads every offer");
                offer
                    .end
                    .send(PartitionKeyOfferEnd::Keep)
                    .assured("the offering unit waits for the end of its offer");
            }
        });
        runtime
            .inner
            .executions
            .get_mut(&domain)
            .assured("the fixture installed the domain's execution")
            .node_tasks
            .insert(
                NodeUnitRef::new(entity.clone(), unit),
                scheduled_unit(commands, question.clone(), answering),
            );
    }
    drop(question);
    let offering = OfferingUnit {
        runtime: runtime.clone(),
        domain: domain.clone(),
        entity,
        transition,
    };
    timeout(Duration::from_secs(30), offering.offer_held_keys())
        .await
        .assured("each unit answers its offers at once");

    let (unit, key) = offers
        .try_recv()
        .assured("a branch that a partition's table names is in use, so it is offered");
    assert_eq!(
        unit,
        Unit::partition(CURRENT),
        "the branch goes on in the partition that took it over"
    );
    let origin = key
        .inherited_origin()
        .assured("the key came from a partition of the topic");
    assert_eq!(
        origin.unit,
        Unit::partition(CURRENT),
        "the claimant is offered the key as its own partition knows it"
    );
    while let Ok((unit, _)) = offers.try_recv() {
        assert_eq!(
            unit,
            Unit::partition(CURRENT),
            "the unit is not asked to take its own copy"
        );
    }
    answers_questions.abort();
}
