//! When a unit offers the keys it holds, to which partition, and what it waits for before it does.
//!
//! Layer: test harness.
//!
//! - **Owns.** How long a unit gives its idle keys to expire, that it offers a branch to the
//!   partition that goes on with it, and that it offers a key only once the owner of the key's new
//!   partition answered, whose one answer covers every key this node knew of by then.
//! - **Depends on.** The production offers of one holder, whose node also runs the claimant and
//!   follows the claimant's partition, a loop that answers for the holder's branches as its own
//!   does, and that partition's owner on another node, which answers only when a test has it do so.
//! - **Must not know.** How the claimant takes an offer, or what the owner does before it answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::EpochLifetimes;
use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    ModelKind, ModelName, NodeUnitRef, ParametrizerPartitionEpoch, PartitionEpochNumber,
    ResolvedParametrizerPartitions,
};
use nervix_primitives::{sync::mpsc, task::spawn, time::timeout};
use nonzero_ext::nonzero;

use super::*;
use crate::runtime::{
    DomainRoutingSnapshot, RelayPartitioning,
    parametrizer_partition::TestBranchPartition,
    partition_holdings::HoldingsTracker,
    processor_partition_moves::ProcessorBranchSlot,
    test_fixtures::{
        SilentOwner, domain, inherited_tenant_key, install_test_domain_revision,
        install_unpaced_test_domain, named, place_test_units, scheduled_unit,
        scheduled_unit_without_reads, string_branch_key, test_execution_revision,
        test_repartitioning_revision, test_unit_transition,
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

/// Where the loop of `transition`'s unit, which holds each key of `held` in the lifetime beside it,
/// is asked. It answers what the unit's offers ask and nothing else.
fn loop_holding(
    runtime: &Runtime,
    domain: &DomainName,
    transition: &UnitPartitionTransition,
    held: impl IntoIterator<Item = (BranchKey, u64)>,
) -> mpsc::Sender<ProcessorUnitRead> {
    let owner = NodeUnitRef::new(
        NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("payments_once")),
        transition.unit,
    );
    let mut instances = if runtime
        .branch_partition_changes(domain, &transition.parametrizer, transition.unit)
        .is_some()
    {
        ProcessorParts::over_named_partition(runtime, domain, &transition.parametrizer, &owner)
    } else {
        ProcessorParts::over_test_partition(runtime, domain, &owner)
    };
    for (key, lifetime) in held {
        // Which branch the unit holds, and not whether it runs, decides where it is offered.
        instances.restored(
            Some(key),
            at(1),
            lifetime,
            ProcessorBranchSlot::Changing { claimed_copy: None },
        );
    }
    let (reads, mut questions) = mpsc::channel(1);
    let runtime = runtime.clone();
    let domain = domain.clone();
    let transition = transition.clone();
    spawn(async move {
        while let Some(read) = questions.recv().await {
            let ProcessorUnitRead::PartitionOfBranch(question) = read else {
                panic!("an offer only asks which partition goes on with a branch");
            };
            question.answer(&runtime, &domain, &transition, &instances);
        }
    });
    reads
}

/// The unit four partitions placed `beta` and `zeta` in.
const HOLDER: Unit = Unit::partition(1);

/// The unit eight partitions place them in.
const CLAIMANT: Unit = Unit::partition(5);

/// How long a test waits before it reports an offer that never comes.
const WAIT: Duration = Duration::from_secs(30);

/// The keys the holder has, in the order in which it offers them.
fn held_keys() -> [BranchKey; 2] {
    let mut keys = ["beta", "zeta"]
        .map(|name| string_branch_key("tenant", name).expect("the fixture's branches have keys"));
    keys.sort_by_key(BranchKey::fingerprint);
    keys
}

/// The claimant's end of the offers it gets.
struct Claimant {
    commands: mpsc::Receiver<ProcessorNodeCommand>,
}

impl Claimant {
    /// The next offer. The holder waits for its end.
    async fn offered(&mut self) -> OfferedKey {
        let command = timeout(WAIT, self.commands.recv())
            .await
            .expect("the holder offers a key")
            .expect("the node runs the claimant");
        let ProcessorNodeCommand::PartitionOffer(offered) = command else {
            panic!("nobody asks the claimant for anything else");
        };
        offered
    }

    /// Has the holder keep the key it offers next, which it then offers once more after this scan's
    /// first round. Returns the key.
    async fn has_the_next_one_kept(&mut self) -> BranchKey {
        let OfferedKey { key, end, .. } = self.offered().await;
        end.send(PartitionKeyOfferEnd::Keep)
            .expect("the holder waits for the end of its offer");
        key
    }

    fn assert_offered_nothing(&mut self, because: &str) {
        assert!(self.commands.try_recv().is_err(), "{because}");
    }
}

/// A node that runs the holder of [`held_keys`], the first in lifetime 1 and the second in lifetime
/// 2, and the claimant they belong to now.
struct HoldersNode {
    offers: PartitionKeyOffers,
    /// The table of the claimant's partition on this node.
    partition: TestBranchPartition,
    /// The owner of that partition, on another node.
    owner: SilentOwner,
    claimant: Claimant,
    _holdings: HoldingsTracker,
}

impl HoldersNode {
    async fn new() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let owner = SilentOwner::beside(&runtime).await;
        let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("payments_once"));
        let divided_by =
            |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count));
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: divided_by(nonzero!(8u16)),
            previous: divided_by(nonzero!(4u16)),
            holding: Default::default(),
            unit: HOLDER,
        };
        let partition = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &transition.parametrizer,
            CLAIMANT,
            transition.epoch,
            owner.node.clone(),
        );
        let mut revision = test_execution_revision(&domain, Vec::new());
        place_test_units(&mut revision, &entity, [CLAIMANT], &named("node-1"));
        install_test_domain_revision(
            &runtime,
            &domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
        let (commands, received) = mpsc::channel(1);
        let reads = loop_holding(
            &runtime,
            &domain,
            &transition,
            held_keys().into_iter().zip(1..),
        );
        let (uncommanded, _) = mpsc::channel(1);
        let mut execution = runtime
            .inner
            .executions
            .get_mut(&domain)
            .expect("the node runs the domain");
        execution.node_tasks.insert(
            NodeUnitRef::new(entity.clone(), CLAIMANT),
            scheduled_unit_without_reads(commands, spawn(async {})),
        );
        execution.node_tasks.insert(
            NodeUnitRef::new(entity.clone(), HOLDER),
            scheduled_unit(uncommanded, reads, spawn(async {})),
        );
        drop(execution);
        let holdings = HoldingsTracker::begin(
            &runtime,
            DomainNodeUnitRef::new(entity.clone().in_domain(&domain), HOLDER),
            &transition,
            held_keys().map(|key| (Some(key), nervix_models::InheritedCopyStanding::Retained)),
        );
        // Keys that never expire leave the unit nothing to wait for but one scan.
        let mut offers = PartitionKeyOffers::begin(&runtime, &domain, entity, transition, None);
        offers.scanned(at(1));
        Self {
            offers,
            partition,
            owner,
            claimant: Claimant { commands: received },
            _holdings: holdings,
        }
    }

    /// An expiry scan of the holder passes, after which it offers its keys.
    fn scan(&mut self) {
        self.offers.scanned(at(2));
    }
}

/// The owner of the keys' new partition tells its followers about them one after another, and this
/// node can be the first one. The claimant may restore on any of the others next, so the holder
/// offers nothing before that owner answers. One answer is enough for both keys, and for the round
/// in which the holder offers them once more.
#[nervix_primitives::test]
async fn a_unit_offers_its_keys_once_the_owner_of_their_partition_answered() {
    let [first, second] = held_keys();
    let mut node = HoldersNode::new().await;
    node.partition
        .replace(1, [(first.clone(), 1), (second.clone(), 2)]);
    node.scan();
    node.owner.until_asked_about_its_table().await;
    node.claimant
        .assert_offered_nothing("the owner may still be telling other nodes about the keys");

    node.owner.confirm_table();
    assert_eq!(node.claimant.has_the_next_one_kept().await, first);
    // From here on another question would keep the scan waiting for good.
    node.owner.fall_silent();
    assert_eq!(node.claimant.has_the_next_one_kept().await, second);
    assert_eq!(node.claimant.has_the_next_one_kept().await, first);
    assert_eq!(node.claimant.has_the_next_one_kept().await, second);
}

/// The answer to an earlier question says nothing about a key that came into the table since. The
/// holder asks again before it offers that one.
#[nervix_primitives::test]
async fn a_key_that_came_in_after_the_question_waits_for_another_answer() {
    let [first, second] = held_keys();
    let mut node = HoldersNode::new().await;
    node.partition.replace(1, [(first.clone(), 1)]);
    node.owner.confirm_table();
    node.scan();
    let offered = node.claimant.offered().await;
    assert_eq!(offered.key, first);

    node.owner.fall_silent();
    node.partition
        .publish(2, [(second.clone(), 2, BranchDecisionKind::Create)]);
    offered
        .end
        .send(PartitionKeyOfferEnd::Keep)
        .expect("the holder waits for the end of its offer");
    node.owner.until_asked_about_its_table_times(2).await;
    node.claimant
        .assert_offered_nothing("the owner may still be telling other nodes about the second key");

    node.owner.confirm_table();
    assert_eq!(node.claimant.has_the_next_one_kept().await, second);
}

/// An owner that refuses an answer says nothing about its followers. Its keys wait for the next
/// scan, which asks again.
#[nervix_primitives::test]
async fn the_keys_of_an_owner_that_refuses_wait_for_the_next_scan() {
    let [first, second] = held_keys();
    let mut node = HoldersNode::new().await;
    node.partition
        .replace(1, [(first.clone(), 1), (second.clone(), 2)]);
    node.owner.lose_graphs();
    node.scan();
    node.owner.until_asked_about_its_table().await;
    node.scan();
    node.owner.until_asked_about_its_table_times(2).await;
    node.claimant
        .assert_offered_nothing("the owner refused to answer the first scan");

    node.owner.confirm_table();
    node.scan();
    assert_eq!(node.claimant.has_the_next_one_kept().await, first);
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
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let owner = SilentOwner::beside(&runtime).await;
    let four = ResolvedParametrizerPartitions::Inherited(nonzero!(4u16));
    let eight = ResolvedParametrizerPartitions::Inherited(nonzero!(8u16));
    let grown = ParametrizerPartitionEpoch::changed(None, four, eight);
    let entity = NodeRef::new(
        ModelKind::Deduplicator,
        named::<ModelName>("distinct_orders"),
    );
    let mut revision = test_repartitioning_revision(&domain, &grown, []);
    let units = || (0..8).map(Unit::partition);
    place_test_units(&mut revision, &entity, units(), &named("node-1"));
    install_test_domain_revision(
        &runtime,
        &domain,
        revision,
        DomainRoutingSnapshot::default(),
    );
    let transition = test_unit_transition(&grown, Unit::partition(FORMER));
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
            owner.node.clone(),
        );
        let named_here = lifetimes.remove(&unit).map(|lifetime| {
            (
                inherited_tenant_key("acme", partition, transition.epoch),
                lifetime,
            )
        });
        table.replace(1, named_here);
    }
    owner.confirm_table();
    let held = inherited_tenant_key("acme", FORMER, PartitionEpochNumber::FIRST);
    let _holdings = HoldingsTracker::begin(
        &runtime,
        DomainNodeUnitRef::new(entity.clone().in_domain(&domain), transition.unit),
        &transition,
        [(
            Some(held.clone()),
            nervix_models::InheritedCopyStanding::Retained,
        )],
    );

    // Either unit answers that it takes no key now, and tells the test that it was asked.
    let (asked, mut offers) = mpsc::channel(8);
    let reads = loop_holding(&runtime, &domain, &transition, [(held, HELD)]);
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
                scheduled_unit(commands, reads.clone(), answering),
            );
    }
    let offering = OfferingUnit {
        runtime: runtime.clone(),
        domain: domain.clone(),
        entity,
        transition,
    };
    timeout(WAIT, offering.offer_held_keys())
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
}
