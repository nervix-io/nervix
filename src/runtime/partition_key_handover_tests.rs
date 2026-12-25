//! How long records of a key wait at a unit that has the key's state for another partition, and what
//! the unit does to end that.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Tests of the wait for a key's hand-over: which unit it asks to take the key over and
//!   when, when it asks again, and everything that ends it.
//! - **Depends on.** The wait, the branch tables of a grown topic's partitions, the units' published
//!   holdings, a scheduled unit that takes commands and a node beside this one that takes demands.
//! - **Must not know.** What a unit does with a demand, or how a request is sent again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, num::NonZeroU16, time::Duration};

use futures_util::FutureExt as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{BranchDecisionKind, PartitionKeyDemandResponse, Transport};
use nervix_models::{
    ModelName, NodeUnitRef, ParametrizerPartitionEpoch, ResolvedParametrizerPartitions,
};
use nervix_primitives::{sync::mpsc, task::spawn, time::timeout};

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_interconnect},
    registry::ExecutionRevision,
    runtime::{
        DomainRoutingSnapshot, DomainsElsewhere, RelayPartitioning,
        parametrizer_partition::TestBranchPartition,
        partition_holdings::HoldingsTracker,
        relay_interaction::RELAY_INTERACTION_COMMAND_CAPACITY,
        test_fixtures::{
            attach_loopback_cluster_over, domain, inherited_tenant_key,
            install_test_domain_revision, install_unpaced_test_domain, leave_test_units_unowned,
            named, place_test_units, scheduled_unit_without_reads, test_repartitioning_revision,
        },
        units_taken_away::NamedUnits,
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

/// The node that runs the topic's partitions and the holder.
fn holders_node() -> ClusterNodeName {
    named("node-1")
}

/// The node beside it, where some tests place the claimant.
fn node_beside() -> ClusterNodeName {
    named("node-2")
}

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
        Self::over(test_interconnect("test", &holders_node()).await).await
    }

    /// The topic after its branch moved, with the claimant's unit on the node beside this one.
    async fn with_the_claimant_beside() -> (Self, NodeBeside) {
        let authority = TestCertificateAuthority::generate();
        let interconnect = authority.interconnect("test", &holders_node()).await;
        let beside = NodeBeside::start(&authority, interconnect.clone()).await;
        let topic = Self::over(interconnect).await;
        topic.show_claimant_table();
        topic.install_revision(&node_beside());
        (topic, beside)
    }

    /// The topic on a node with the transport `interconnect`, which has yet to see the table of the
    /// claimant's partition.
    async fn over(interconnect: Transport) -> Self {
        let node = holders_node();
        let runtime = Runtime::default();
        attach_loopback_cluster_over(&runtime, &node, interconnect).await;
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
        topic.install_revision(&node);
        topic
    }

    /// Installs a revision that places the claimant's unit on `node`, in place of the one before it.
    fn install_revision(&self, node: &ClusterNodeName) {
        self.install_units([(CLAIMANT, node.clone())]);
    }

    /// Installs a revision that places each of `units` on its node, in place of the one before it.
    fn install_units(&self, units: impl IntoIterator<Item = (Unit, ClusterNodeName)>) {
        let mut revision = test_repartitioning_revision(&self.domain, &self.grown, []);
        for (unit, node) in units {
            place_test_units(&mut revision, &self.entity, [unit], &node);
        }
        self.install(revision);
    }

    /// Installs a revision of a leader that found no node for the claimant's unit, as after its
    /// owner left while no other node could take units over.
    fn leave_claimant_unowned(&self) {
        let mut revision = test_repartitioning_revision(&self.domain, &self.grown, []);
        leave_test_units_unowned(&mut revision, &self.entity, [CLAIMANT]);
        self.install(revision);
    }

    fn install(&self, revision: Arc<ExecutionRevision>) {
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

    /// Has a swap run that ends `unit` because the cluster took it from this node, until the answer
    /// is dropped.
    fn take_away(&self, unit: Unit) -> NamedUnits {
        let unit = DomainNodeUnitRef::new(self.entity.in_domain(&self.domain), unit);
        self.runtime
            .inner
            .units_taken_away
            .name(BTreeSet::from([unit]))
    }

    /// The claim that the holder demands from the claimant.
    fn claim(&self) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
            epoch: self.transition.epoch,
            holder: HOLDER,
            claimant: CLAIMANT,
        }
    }

    /// Schedules the claimant's unit on this node, and returns what it is told.
    fn schedule_claimant(&self) -> mpsc::Receiver<ProcessorNodeCommand> {
        let (commands, received) = mpsc::channel(RELAY_INTERACTION_COMMAND_CAPACITY);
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

/// The node beside the topic's one. It takes each demand for a unit of its own at once, as a node
/// does whose unit takes part in the change.
struct NodeBeside {
    transport: Transport,
    demands: mpsc::UnboundedReceiver<PartitionKeyDemandRequest>,
    /// The transport of the topic's node, which hears of this node's departure and return.
    interconnect: Transport,
}

impl NodeBeside {
    /// Starts the node beside the one with the transport `interconnect`.
    async fn start(authority: &TestCertificateAuthority, interconnect: Transport) -> Self {
        let transport = authority.interconnect("test", &node_beside()).await;
        let (taken, demands) = mpsc::unbounded_channel();
        transport
            .register_handler::<PartitionKeyDemandRequest, _, _>(move |_context, request| {
                taken
                    .send(request)
                    .assured("the test reads the demands as long as the node runs");
                std::future::ready(PartitionKeyDemandResponse { result: Ok(()) })
            })
            .assured("the fixture registers its one handler once");
        let node = Self {
            transport,
            demands,
            interconnect,
        };
        node.returns();
        node
    }

    /// Membership no longer lists the node, as after its process ended.
    fn leaves(&self) {
        self.interconnect
            .replace_live_nodes(&BTreeSet::from([holders_node()]));
    }

    /// Membership lists the node, as after its process started. A departure withdraws the node's
    /// address as well, so the address comes back with it.
    fn returns(&self) {
        self.interconnect
            .replace_live_nodes(&BTreeSet::from([holders_node(), node_beside()]));
        self.interconnect
            .register_outbound_target(node_beside(), self.transport.local_addr().into());
    }
}

/// `beta` as the holder has it, from before the topic grew.
fn older_beta() -> BranchKey {
    inherited_tenant_key("beta", 1, PartitionEpochNumber::FIRST)
}

/// How the holder's wait for `beta` ended.
fn ended(end: HandoverEnd) -> EndedHandover {
    EndedHandover {
        key: older_beta(),
        end,
    }
}

/// Expects that `wait` ends at once, because nobody is sure to take the key over any more.
async fn assert_abandoned(wait: impl Future<Output = EndedHandover>) {
    let given_up = timeout(AT_ONCE, wait)
        .await
        .expect("the holder does not wait for a node that no other one replaces");
    assert_eq!(given_up, ended(HandoverEnd::Abandoned));
}

/// Expects that `wait` ends at once, because its unit was taken from this node.
async fn assert_taken_away(wait: impl Future<Output = EndedHandover>) {
    let given_up = timeout(AT_ONCE, wait)
        .await
        .expect("nothing else ends a wait in a unit that nobody turns to any more");
    assert_eq!(given_up, ended(HandoverEnd::TakenAway));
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
    assert_eq!(finished, ended(HandoverEnd::GoesOn));
    assert!(
        received.try_recv().is_err(),
        "the claimant was asked only once"
    );
}

/// Any number of holders can wait for one unit to take their keys over. Only one of their demands at
/// a time waits among the unit's commands, so a command that comes after all of them is taken third
/// at the latest. The unit still gets every demand.
#[nervix_primitives::test]
async fn a_command_goes_before_all_but_two_of_the_demands_that_wait_for_a_unit() {
    const DEMANDS: usize = 8;
    let topic = GrownTopic::new().await;
    let mut received = topic.schedule_claimant();
    let _claimant = topic.begin_claimant();
    let request = PartitionKeyDemandRequest {
        subject: topic.claim(),
        key: BranchKey::to_remote_key(&Some(topic.newer_beta())),
    };
    for _ in 0..DEMANDS {
        topic
            .runtime
            .answer_partition_key_demand(request.clone())
            .expect("the unit takes part in the change");
    }
    // Every demand waits on a task of its own, which this lets run up to its wait.
    nervix_primitives::task::yield_now().await;
    let commands = topic
        .runtime
        .processor_unit_commands(&request.subject, CLAIMANT)
        .expect("the fixture scheduled the unit");
    let mut retiring = Box::pin(commands.send(ProcessorNodeCommand::PartitionTransitionRetired));
    assert!(futures_util::poll!(retiring.as_mut()).is_pending());

    let taking = async {
        let mut demands_before_command = None;
        let mut demands = 0_usize;
        while demands < DEMANDS || demands_before_command.is_none() {
            nervix_primitives::task::consume_budget().await;
            let command = received.recv().await;
            match command.assured("the test holds a sender of the unit's commands") {
                ProcessorNodeCommand::PartitionDemand(_) => {
                    demands = demands
                        .checked_add(1)
                        .assured("the test makes only a few demands");
                }
                ProcessorNodeCommand::PartitionTransitionRetired => {
                    demands_before_command = Some(demands);
                }
                _ => panic!("the test sends the unit no other command"),
            }
        }
        demands_before_command
    };
    let (retired, demands_before_command) =
        timeout(AT_ONCE, async { futures_util::join!(retiring, taking) })
            .await
            .expect("the unit gets every command that was sent");
    retired.means_shutdown("the unit of the test");
    assert_eq!(demands_before_command, Some(2));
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
    let finished = timeout(AT_ONCE, wait)
        .await
        .expect("the wait ends once the branch ended in the partition that took it over");
    assert_eq!(finished, ended(HandoverEnd::GoesOn));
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

    topic.install_revision(&holders_node());
    let mut after = topic.schedule_claimant();
    assert!(wait.as_mut().now_or_never().is_none());
    let demanded = next_demand(&mut after).await;
    assert_eq!(demanded.key, topic.newer_beta());
}

/// A node forgets with its process which keys were demanded from its units. So a demand counts only
/// as long as the run of the node that took it.
#[nervix_primitives::test]
async fn a_demand_is_lost_once_the_run_of_the_node_that_took_it_ended() {
    let (topic, mut beside) = GrownTopic::with_the_claimant_beside().await;
    let claim = topic.claim();
    let demanded = topic.newer_beta();
    let taken = timeout(
        AT_ONCE,
        topic.runtime.demand_partition_key(&claim, &demanded),
    )
    .await
    .expect("a node within reach answers at once")
    .assured("the node beside takes every demand");
    let request = beside
        .demands
        .recv()
        .await
        .assured("the node that answered has the demand");
    assert_eq!(request.subject, claim);
    assert_eq!(request.key, BranchKey::to_remote_key(&Some(demanded)));

    let mut lost = std::pin::pin!(topic.runtime.until_demand_is_lost(taken));
    assert!(lost.as_mut().now_or_never().is_none());
    beside.leaves();
    timeout(AT_ONCE, lost)
        .await
        .expect("the demand is lost once the node that took it left");
}

/// The node that runs the claimant's unit can be away while an older record arrives at the holder,
/// and return without a new revision, because nobody moved its units. Then the key is demanded from
/// it.
#[nervix_primitives::test]
async fn a_key_is_demanded_once_the_node_of_the_unit_it_belongs_to_is_back() {
    let (topic, mut beside) = GrownTopic::with_the_claimant_beside().await;
    beside.leaves();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    assert!(
        beside.demands.try_recv().is_err(),
        "nobody can ask a node that is away"
    );

    beside.returns();
    let demanded = timeout(AT_ONCE, async {
        nervix_primitives::select! {
            biased;
            demanded = beside.demands.recv() => demanded,
            _ = wait => panic!("the holder still has a branch that goes on elsewhere"),
        }
    })
    .await
    .expect("the key is demanded once the node is back")
    .assured("the node beside keeps its handler");
    assert_eq!(demanded.subject, topic.claim());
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

/// When every node stops at once, the claimant's one can leave before its unit took the key over. No
/// other node takes that unit, so the holder's records would wait for it without end.
#[nervix_primitives::test]
async fn a_wait_is_given_up_once_the_claimants_node_left_while_every_node_stops() {
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    let mut wait = std::pin::pin!(topic.handover().finished());
    topic.runtime.mark_node_saving(DomainsElsewhere::NONE);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the claimant's node can still take the key over"
    );

    beside.leaves();
    assert_abandoned(wait).await;
}

/// The claimant's node can also have left before the holder's one learns that no other node takes
/// units over. A cordoned node that goes on running a part of the domain takes none either.
#[nervix_primitives::test]
async fn a_wait_is_given_up_once_no_node_can_take_the_claimants_unit_over() {
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    beside.leaves();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    topic.runtime.mark_node_saving(DomainsElsewhere::Every);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "another node can still take the claimant's unit over"
    );

    let runs_on_a_cordoned_node = BTreeSet::from([topic.domain.clone()]);
    topic
        .runtime
        .mark_node_saving(DomainsElsewhere::Only(runs_on_a_cordoned_node));
    assert_abandoned(wait).await;
}

/// The plan that follows the departure of the claimant's node names no owner for its unit when no
/// other node could take it. The next plan can still name one, until every node stops.
#[nervix_primitives::test]
async fn a_wait_is_given_up_once_no_node_is_left_that_can_own_the_claimants_unit() {
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    beside.leaves();
    topic.leave_claimant_unowned();
    topic.runtime.mark_node_saving(DomainsElsewhere::Every);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the next plan can still place the claimant's unit"
    );

    topic.runtime.mark_node_saving(DomainsElsewhere::NONE);
    assert_abandoned(wait).await;
}

/// The claimant asks the owner of every unit for the key before it takes it over. So the wait is
/// given up as well once the node of any other unit left.
#[nervix_primitives::test]
async fn a_wait_is_given_up_once_a_node_left_that_the_claimant_has_to_ask() {
    const ANOTHER: Unit = Unit::partition(7);
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    topic.install_units([(CLAIMANT, holders_node()), (ANOTHER, node_beside())]);
    let mut wait = std::pin::pin!(topic.handover().finished());
    topic.runtime.mark_node_saving(DomainsElsewhere::NONE);
    assert!(wait.as_mut().now_or_never().is_none());

    beside.leaves();
    assert_abandoned(wait).await;
}

/// A node that stops alone goes on waiting: another one takes the claimant's unit over, and the key
/// is demanded there.
#[nervix_primitives::test]
async fn a_saving_node_waits_for_the_next_owner_of_the_unit_a_key_belongs_to() {
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    topic.runtime.mark_node_saving(DomainsElsewhere::Every);
    beside.leaves();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());

    topic.install_revision(&holders_node());
    let mut received = topic.schedule_claimant();
    let _claimant = topic.begin_claimant();
    assert!(wait.as_mut().now_or_never().is_none());
    let demanded = next_demand(&mut received).await;
    assert_eq!(demanded.key, topic.newer_beta());
}

/// The table that may name the held branch can be on a node that left. While every node stops,
/// nothing says any more where the branch goes on, so the wait is given up.
#[nervix_primitives::test]
async fn a_wait_is_given_up_once_a_table_it_needs_left_with_its_node() {
    let (topic, beside) = GrownTopic::with_the_claimant_beside().await;
    // The partition's owner is the node beside, and this node has not seen the table yet.
    let _unread = topic.runtime.install_test_branch_partition_of_epoch(
        &topic.domain,
        &topic.transition.parametrizer,
        CLAIMANT,
        topic.transition.epoch,
        node_beside(),
    );
    beside.leaves();
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the partition can still get another owner, who answers"
    );

    topic.runtime.mark_node_saving(DomainsElsewhere::NONE);
    assert_abandoned(wait).await;
}

/// The claimant turns to the next owner of a unit that the cluster took from its node, so this node
/// would never hear that the key left. The swap that ends the unit waits for the unit's records. A
/// record can arrive until then, and its wait ends too. When the swap fails, the unit goes on.
#[nervix_primitives::test]
async fn a_wait_is_given_up_while_a_swap_ends_its_unit_that_was_taken_away() {
    let topic = GrownTopic::new().await;
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());
    let _another = topic.take_away(CLAIMANT);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "the unit that the record waits in stays"
    );

    let taken_away = topic.take_away(HOLDER);
    assert_taken_away(wait).await;
    assert_taken_away(topic.handover().finished()).await;

    drop(taken_away);
    assert!(topic.handover().finished().now_or_never().is_none());
}

/// A node that lost the others may also be unable to read the table that names the branch.
#[nervix_primitives::test]
async fn a_wait_for_a_table_is_given_up_once_its_unit_was_taken_away() {
    let topic = GrownTopic::before_the_move_is_seen().await;
    let mut wait = std::pin::pin!(topic.handover().finished());
    assert!(wait.as_mut().now_or_never().is_none());

    let _taken_away = topic.take_away(HOLDER);
    assert_taken_away(wait).await;
}

/// The key may have left before the cluster took the unit away. Then nothing holds up the records
/// that waited for it.
#[nervix_primitives::test]
async fn a_record_goes_on_in_a_unit_that_was_taken_away_once_its_key_has_left() {
    let mut topic = GrownTopic::new().await;
    topic.holder_forgets();
    let _taken_away = topic.take_away(HOLDER);
    let finished = timeout(AT_ONCE, topic.handover().finished())
        .await
        .expect("nothing is left in the holder to wait for");
    assert_eq!(finished, ended(HandoverEnd::GoesOn));
}
