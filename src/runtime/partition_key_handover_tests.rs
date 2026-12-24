//! How long records of a key wait at a unit that has the key's state for another partition, and what
//! the unit does to end that.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Tests of the wait for a key's hand-over: which unit it asks to take the key over and
//!   when, when it asks again, and everything that ends it.
//! - **Depends on.** The wait, the branch tables of a grown topic's partitions, the units' published
//!   holdings and a scheduled unit that takes commands.
//! - **Must not know.** What a unit does with a demand, or how one travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroU16, time::Duration};

use futures_util::FutureExt as _;
use meticulous::OptionExt as _;
use nervix_interconnect::BranchDecisionKind;
use nervix_models::{
    ModelName, NodeUnitRef, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
};
use nervix_primitives::{sync::mpsc, task::spawn, time::timeout};

use super::*;
use crate::runtime::{
    DomainRoutingSnapshot, RelayPartitioning,
    parametrizer_partition::TestBranchPartition,
    partition_holdings::HoldingsTracker,
    test_fixtures::{
        attach_loopback_cluster, domain, inherited_tenant_key, install_test_domain_revision,
        install_unpaced_test_domain, named, place_test_units, scheduled_unit_without_reads,
        test_repartitioning_revision,
    },
};

/// The partition that older records of `beta` still arrive in. Its unit has the branch that moved.
const HOLDER: Unit = Unit::partition(1);

/// The partition that newer records of `beta` arrive in, which took the branch over.
const CLAIMANT: Unit = Unit::partition(5);

/// The lifetime of the branch that moved, which began before the topic grew.
const MOVED: u64 = 4;

/// How long a test waits for something that is due at once.
const AT_ONCE: Duration = Duration::from_secs(30);

/// A node that runs every partition of a topic which grew from four to eight, and both units of a
/// deduplicator that `beta` concerns. The holder's part in the change has begun, the claimant's has
/// not.
struct GrownTopic {
    runtime: Runtime,
    domain: DomainName,
    entity: NodeRef,
    grown: ParametrizerPartitionEpoch,
    transition: UnitPartitionTransition,
    holder: HoldingsTracker,
    claimant_table: TestBranchPartition,
}

impl GrownTopic {
    /// The topic after a newer record of `beta` moved its branch. This node has seen the table of
    /// every partition.
    async fn new() -> Self {
        let topic = Self::before_the_move_is_seen().await;
        topic.show_claimant_table();
        topic
    }

    /// The same, but this node has yet to see the table of the claimant's partition.
    async fn before_the_move_is_seen() -> Self {
        let node = named::<ClusterNodeName>("node-1");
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
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: grown.number,
            current: RelayPartitioning::of_partitions(inherited(8)),
            previous: RelayPartitioning::of_partitions(inherited(4)),
            unit: HOLDER,
        };
        let mut claimant_table = None;
        for unit in (0..8).map(Unit::partition) {
            let table = runtime.install_test_branch_partition_of_epoch(
                &domain,
                &transition.parametrizer,
                unit,
                transition.epoch,
                node.clone(),
            );
            if unit == CLAIMANT {
                claimant_table = Some(table);
            } else {
                table.replace(1, []);
            }
        }
        let holder = HoldingsTracker::begin(
            &runtime,
            DomainNodeUnitRef::new(entity.clone().in_domain(&domain), HOLDER),
            &transition,
            [Some(older_beta())],
        );
        let topic = Self {
            runtime,
            domain,
            entity,
            grown,
            transition,
            holder,
            claimant_table: claimant_table.assured("the loop installs every partition's table"),
        };
        topic.install_revision();
        topic
    }

    /// Installs a revision that places both units on this node, in place of the one before it.
    fn install_revision(&self) {
        let mut revision = test_repartitioning_revision(&self.domain, &self.grown, []);
        place_test_units(
            &mut revision,
            &self.entity,
            (0..8).map(Unit::partition),
            &named("node-1"),
        );
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            revision,
            DomainRoutingSnapshot::default(),
        );
    }

    /// Shows this node the table of the claimant's partition, which goes on with the moved branch.
    fn show_claimant_table(&self) {
        self.claimant_table.replace(1, [(self.newer_beta(), MOVED)]);
    }

    /// `beta` as the partition that took its branch over names it.
    fn newer_beta(&self) -> BranchKey {
        inherited_tenant_key("beta", 5, self.transition.epoch)
    }

    /// The wait of the holder for the hand-over of `beta`.
    fn handover(&self) -> KeyHandover {
        let unit = KeyHandovers::of(
            self.domain.clone(),
            self.entity.clone(),
            self.transition.clone(),
        );
        KeyHandover::new(
            self.runtime.clone(),
            unit,
            older_beta(),
            HeldCopy::Branch(MOVED),
        )
    }

    /// Schedules the claimant's unit on this node, and returns what it is told.
    fn schedule_claimant(&self) -> mpsc::Receiver<ProcessorNodeCommand> {
        let (commands, received) = mpsc::channel(4);
        let task = spawn(std::future::pending::<()>());
        self.runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the fixture installed the domain's execution")
            .node_tasks
            .insert(
                NodeUnitRef::new(self.entity.clone(), CLAIMANT),
                scheduled_unit_without_reads(commands, task),
            );
        received
    }

    /// Begins the claimant's part in the change.
    fn begin_claimant(&self) -> HoldingsTracker {
        let transition = UnitPartitionTransition {
            unit: CLAIMANT,
            ..self.transition.clone()
        };
        HoldingsTracker::begin(
            &self.runtime,
            DomainNodeUnitRef::new(self.entity.clone().in_domain(&self.domain), CLAIMANT),
            &transition,
            [],
        )
    }

    /// Notes that the holder's node has stored that the branch is gone.
    fn holder_forgets(&mut self) {
        assert!(
            self.holder.retain(|_| false),
            "the holder published the key until now"
        );
        self.holder.publish(0, 0);
    }
}

/// `beta` as the holder has it, from before the topic grew.
fn older_beta() -> BranchKey {
    inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST)
}

/// The next demand among the claimant's commands.
async fn next_demand(received: &mut mpsc::Receiver<ProcessorNodeCommand>) -> DemandedKey {
    let command = timeout(AT_ONCE, received.recv())
        .await
        .expect("the claimant's unit is asked at once")
        .assured("the unit stays scheduled during the test");
    let ProcessorNodeCommand::PartitionDemand(demanded) = command else {
        panic!("the holder only demands that the claimant takes its key over");
    };
    demanded
}

/// The claimant's unit can still be starting when an older record arrives at the holder. It is asked
/// once it takes part in the change. The holder's records go on once the branch has left the holder.
#[nervix_primitives::test]
async fn a_held_key_is_demanded_from_the_unit_it_belongs_to_until_the_key_left() {
    let mut topic = GrownTopic::new().await;
    let mut received = topic.schedule_claimant();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    assert!(
        received.try_recv().is_err(),
        "a unit that has not begun its part cannot take the key over"
    );

    let _claimant = topic.begin_claimant();
    assert!(wait.as_mut().now_or_never().is_none());
    let demanded = next_demand(&mut received).await;
    assert_eq!(demanded.epoch, topic.transition.epoch);
    assert_eq!(demanded.holder, HOLDER);
    assert!(
        BranchKey::same_origin(&Some(demanded.key), &Some(topic.newer_beta())),
        "the claimant is asked for the key as its own partition names it"
    );
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the holder still has the branch"
    );

    topic.holder_forgets();
    let finished = timeout(AT_ONCE, wait)
        .await
        .expect("the wait ends once the branch left the holder");
    assert_eq!(finished, older_beta());
    assert!(
        received.try_recv().is_err(),
        "the claimant was asked only once"
    );
}

/// The partition that took the branch over can end it before its unit has it. Then nothing is left
/// to hand over, and the holder's records go on.
#[nervix_primitives::test]
async fn a_wait_ends_once_no_partition_goes_on_with_the_held_branch() {
    let topic = GrownTopic::new().await;
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());

    topic
        .claimant_table
        .publish(2, [(topic.newer_beta(), MOVED, BranchDecisionKind::Remove)]);
    timeout(AT_ONCE, wait)
        .await
        .expect("the wait ends once the branch ended in the partition that took it over");
}

/// The claimant's unit starts again under each new revision that moves it, and has then lost the
/// demand. So the holder demands the key again.
#[nervix_primitives::test]
async fn a_key_is_demanded_again_after_the_schedule_changed() {
    let topic = GrownTopic::new().await;
    let mut before = topic.schedule_claimant();
    let _claimant = topic.begin_claimant();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    next_demand(&mut before).await;

    topic.install_revision();
    let mut after = topic.schedule_claimant();
    assert!(wait.as_mut().now_or_never().is_none());
    let demanded = next_demand(&mut after).await;
    assert_eq!(demanded.key, topic.newer_beta());
}

/// This node may not have seen the table of every partition yet, one of which can name the held
/// branch. While an owner does not answer, the holder's records wait, and the table is read again.
#[nervix_primitives::test]
async fn a_key_waits_while_a_table_that_may_name_its_branch_cannot_be_read() {
    let topic = GrownTopic::before_the_move_is_seen().await;
    let mut received = topic.schedule_claimant();
    let _claimant = topic.begin_claimant();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    assert!(
        received.try_recv().is_err(),
        "nothing says yet which partition goes on with the branch"
    );

    topic.show_claimant_table();
    let demanded = nervix_primitives::select! {
        biased;
        demanded = next_demand(&mut received) => demanded,
        _ = wait => panic!("the holder still has a branch that goes on elsewhere"),
    };
    assert_eq!(demanded.holder, HOLDER);
}
