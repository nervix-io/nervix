//! Whom a partition waits for before it has another one forget a key it took over.
//!
//! Layer: test harness.
//! - **Owns.** The claims that a former partition keeps a key until every node that runs a part
//!   with state of the key confirmed a table that names the key in its new partition, whatever took
//!   the key over; that a partition which starts again meanwhile keeps the key and still has it
//!   forgotten, that neither partition of the key ends a branch then for want of room, and that a
//!   key which cannot move yet keeps no other one from leaving; that a former partition which starts
//!   again from an older copy forgets a key once more, that it is asked for that only once its owner
//!   was heard from, that an answer of its last owner does not settle what its next one has, that it
//!   is asked as well while another partition has yet to answer, that a key which ended meanwhile
//!   does not begin again, and that it ends no key only because it was asked for it; that a key which
//!   began after its node failed to change the count is not taken for such an ended one; that a
//!   former partition out of reach holds back only its own keys; that the wait ends with the return
//!   of such a node; that it holds back nothing else, neither a record nor a takeover, nor a key it
//!   has no state of, nor an older record that still arrives in the former partition; that a node
//!   without state of the key holds nothing back; that the schedule which replaces such a node names
//!   whom the partition waits for from then on; and that a key counts only in the partition it lives
//!   in.
//! - **Depends on.** The production schedule application and partition owner services of one node,
//!   and the transports of two more.
//! - **Must not know.** How a node tells from its tables that a key's state may go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{
    BranchClaimRequest, BranchPublicationResponse, PartitionCatalogEntry, PartitionCatalogKey,
    PartitionCatalogShard, PartitionCatalogStatus, PartitionTransitionAnswer,
    PartitionTransitionRequest, PartitionTransitionResponse, Transport,
};
use nervix_models::{
    CoordinationIdentity, MaterializedRelayState, Model, NodeEndpoint, NodeSchedule,
    ParametrizerPartitionEpoch, ScheduledDomain,
};
use nervix_primitives::{
    sync::{
        Mutex, MutexGuard, Notify,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::timeout,
};
use nonzero_ext::nonzero;

use super::{
    follower_tests::{NO_MAINTENANCE_TICK, runtime_looking_every},
    tests::at,
    transition_tests::{
        HANG_GUARD, KeyToMove, TestNode, changed_epoch, direct, first_epoch, inherited,
        inherited_tenant, lifetimes_after, local, moved_tenants, scheduled, scheduled_with,
        takes_the_table_of, tenant_relay, with_partition_on,
    },
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::test_fixtures::{domain, named},
};

/// Another node of the cluster, which follows the partitions of the node under test.
struct OtherNode {
    name: ClusterNodeName,
    transport: Transport,
    /// Whether the node runs graphs. Until it does it has no table, and answers so.
    runs_graphs: Arc<AtomicBool>,
}

impl OtherNode {
    async fn start(name: &str, authority: &TestCertificateAuthority) -> Self {
        let name = named(name);
        let transport = authority.interconnect("test", &name).await;
        let runs_graphs = Arc::new(AtomicBool::new(true));
        transport
            .register_handler::<BranchPublicationRequest, _, _>({
                let runs_graphs = runs_graphs.clone();
                move |_context, news| {
                    let runs_graphs = runs_graphs.clone();
                    async move {
                        if runs_graphs.load(Ordering::SeqCst) {
                            takes_the_table_of(&news)
                        } else {
                            BranchPublicationResponse {
                                result: Err(BranchExchangeRefusal::RunsNoGraph),
                            }
                        }
                    }
                }
            })
            .assured("the node hears partition owners in this one place");
        Self {
            name,
            transport,
            runs_graphs,
        }
    }
}

/// A former partition that another node runs. It answers what the new partition of its keys asks.
#[derive(Clone)]
struct FormerPartitionElsewhere {
    key: BranchKey,
    /// Whether the partition has the key's branch.
    has_key: Arc<AtomicBool>,
    /// How often another partition asked which of its keys this one has.
    asked: Arc<AtomicUsize>,
    /// Notified each time the partition forgot the key.
    forgot: Arc<Notify>,
    /// Held by a test for as long as the partition's answer that it forgot the key is on its way.
    answer_on_its_way: Arc<Mutex<()>>,
}

impl FormerPartitionElsewhere {
    /// The former partition of `key`, as `node` runs it. It does not have the key at first.
    fn run_by(node: &OtherNode, key: &BranchKey) -> Self {
        let partition = Self {
            key: key.clone(),
            has_key: Arc::new(AtomicBool::new(false)),
            asked: Arc::new(AtomicUsize::new(0)),
            forgot: Arc::new(Notify::new()),
            answer_on_its_way: Arc::new(Mutex::new(())),
        };
        node.transport
            .register_handler::<BranchClaimRequest, _, _>({
                let partition = partition.clone();
                move |_context, BranchClaimRequest(request)| {
                    let partition = partition.clone();
                    async move {
                        PartitionTransitionResponse {
                            result: Ok(partition.answer(&request).await),
                        }
                    }
                }
            })
            .assured("the node hears claimants in this one place");
        partition
    }

    async fn answer(&self, request: &PartitionTransitionRequest) -> PartitionTransitionAnswer {
        match request {
            PartitionTransitionRequest::CatalogShard { .. } => {
                self.asked.fetch_add(1, Ordering::SeqCst);
                let mut keys = Vec::new();
                if self.has_key.load(Ordering::SeqCst) {
                    keys.push(PartitionCatalogEntry {
                        key: PartitionCatalogKey::from(&self.key),
                        status: PartitionCatalogStatus::Claimable,
                    });
                }
                PartitionTransitionAnswer::CatalogShard(PartitionCatalogShard { keys, next: None })
            }
            PartitionTransitionRequest::Forget { .. } => {
                self.has_key.store(false, Ordering::SeqCst);
                self.forgot.notify_one();
                drop(self.answer_on_its_way.lock().await);
                PartitionTransitionAnswer::Forgotten
            }
            PartitionTransitionRequest::Release { .. } => {
                assert!(
                    !self.has_key.load(Ordering::SeqCst),
                    "nobody takes the key over from here"
                );
                PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld)
            }
            PartitionTransitionRequest::Locate { .. } => PartitionTransitionAnswer::Located(None),
            PartitionTransitionRequest::Takeover { .. }
            | PartitionTransitionRequest::ClaimStatus { .. } => {
                unreachable!("a declared count asks no takeover question")
            }
        }
    }
}

/// A key that begins in partition 5 of the node under test while the change from four partitions to
/// eight goes on. The key's former partition runs on another node, and does not have the key.
struct KeyFormerlyElsewhere {
    cluster: Cluster,
    key: BranchKey,
    /// The former partition as the second node runs it, which is its first owner.
    former: FormerPartitionElsewhere,
}

impl KeyFormerlyElsewhere {
    const HOLDER: Unit = Unit::partition(1);
    const CLAIMANT: Unit = Unit::partition(5);

    async fn start() -> Self {
        let cluster = Cluster::start().await;
        cluster.reaches(&[&cluster.second, &cluster.third]);
        let (from, to) = (direct(4), direct(8));
        let key = moved_tenants(from, Self::HOLDER, to, Self::CLAIMANT)
            .next()
            .assured("some tenant of ten thousand moves between the two partitions");
        let former = FormerPartitionElsewhere::run_by(&cluster.second, &key);
        let moved = Self {
            cluster,
            key,
            former,
        };
        let node = &moved.cluster.node;
        for epoch in [first_epoch(from), changed_epoch(from, to)] {
            moved
                .run_former_partition_on(&epoch, &moved.cluster.second)
                .await;
        }
        node.activate().await;
        moved.hear_of_former_partition(1, None).await;
        node.place(&moved.key, at(1))
            .await
            .assured("a key that no partition has gets its place at once");
        moved
    }

    /// Applies the schedule of `epoch` in which `owner` runs the former partition.
    async fn run_former_partition_on(&self, epoch: &ParametrizerPartitionEpoch, owner: &OtherNode) {
        let schedule = with_partition_on(scheduled(epoch), Self::HOLDER, owner.name.clone());
        self.cluster.node.apply(&schedule).await;
    }

    /// The owner of the former partition tells this node its complete table at `version`, which has
    /// the key's branch in the lifetime `named` or no branch at all.
    async fn hear_of_former_partition(&self, version: u64, named: Option<u64>) {
        self.hear_of_partition(Self::HOLDER, version, named).await;
    }

    /// The same as [`Self::hear_of_former_partition`] for partition `unit`, which runs on another
    /// node too.
    async fn hear_of_partition(&self, unit: Unit, version: u64, named: Option<u64>) {
        let branches = named.map(|lifetime| (self.key.clone(), lifetime));
        TestBranchPartition {
            service: self.cluster.node.service(unit),
        }
        .receive_complete_table(version, branches)
        .await;
    }

    /// The former partition names the key again, and the new one asks it to forget the key. The
    /// answer is on its way for as long as the caller keeps what this returns.
    async fn ask_without_an_answer_yet(&self) -> MutexGuard<'_, ()> {
        let on_its_way = self.former.answer_on_its_way.lock().await;
        self.former.has_key.store(true, Ordering::SeqCst);
        self.hear_of_former_partition(2, Some(1)).await;
        self.look_once().await;
        timeout(HANG_GUARD, self.former.forgot.notified())
            .await
            .assured("the partition that names the key is asked to forget it");
        on_its_way
    }

    /// The new partition looks once for keys that others have for it. This does not wait for the
    /// answer to a forget that the partition asks for.
    async fn look_once(&self) {
        let node = &self.cluster.node;
        let clock = node
            .runtime
            .domain_clock_lifecycle(&domain("default"))
            .assured("this node has the domain");
        node.bring_followers_up_to_date(Self::CLAIMANT).await;
        node.runtime
            .claim_moved_keys(&node.service(Self::CLAIMANT), &clock)
            .await;
    }

    /// The new partition looks several times for keys that others have for it.
    async fn look_for_keys(&self) {
        for _ in 0..3 {
            self.cluster.node.take_keys_over(Self::CLAIMANT).await;
        }
    }
}

/// The node under test, which owns every partition, and two more nodes of its cluster. Both are out
/// of its reach at first.
struct Cluster {
    node: TestNode,
    second: OtherNode,
    third: OtherNode,
}

impl Cluster {
    async fn start() -> Self {
        Self::start_in(Runtime::default()).await
    }

    /// The cluster whose node under test runs in `runtime`.
    async fn start_in(runtime: Runtime) -> Self {
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &local()).await;
        Self {
            node: TestNode::start_in(runtime, transport).await,
            second: OtherNode::start("node-2", &authority).await,
            third: OtherNode::start("node-3", &authority).await,
        }
    }

    /// From now on the node under test reaches `others` and no other node.
    fn reaches(&self, others: &[&OtherNode]) {
        let transport = self.node.transport();
        let mut live = BTreeSet::from([local()]);
        for other in others {
            live.insert(other.name.clone());
        }
        transport.replace_live_nodes(&live);
        for other in others {
            transport.register_outbound_target(
                other.name.clone(),
                NodeEndpoint::from(other.transport.local_addr()),
            );
        }
    }
}

impl TestNode {
    /// Waits until partition `unit` no longer holds the branch of `key`.
    async fn until_forgotten(&self, unit: Unit, key: &BranchKey) {
        let mut changes = self.service(unit).changes();
        while self.holds(unit, key).await {
            nervix_primitives::task::consume_budget().await;
            changes
                .changed()
                .await
                .assured("this node keeps the partition's service installed");
        }
    }
}

/// A relay in `epoch` that keeps a row of each branch. `keeper` names the node that runs a unit of
/// it, and so keeps the rows of that unit's keys.
fn tenant_rows(
    epoch: &ParametrizerPartitionEpoch,
    keeper: impl Fn(Unit) -> ClusterNodeName,
) -> NodeSchedule {
    let mut units = epoch.partitions.units();
    units.extend(epoch.holding_units());
    let mut rows = tenant_relay(
        "tenant_rows",
        epoch,
        Some(MaterializedRelayState::LastByTimestamp),
    )
    .with_units(&units);
    for unit in units {
        let keeper = keeper(unit);
        let placed = rows
            .placement
            .place_unit(unit, Some(keeper.clone()), vec![keeper]);
        assert!(placed, "the relay is scheduled as the unit");
    }
    rows
}

/// The test domain in `epoch` with [`tenant_rows`] as its relay of the parametrizer's branches.
fn scheduled_with_rows(
    epoch: &ParametrizerPartitionEpoch,
    keeper: impl Fn(Unit) -> ClusterNodeName,
) -> ScheduledDomain {
    scheduled_with(epoch, vec![tenant_rows(epoch, keeper)])
}

/// [`scheduled_with_rows`] with room for `max_branches` in all partitions together.
fn scheduled_with_room_for(
    max_branches: NonZeroU64,
    epoch: &ParametrizerPartitionEpoch,
    keeper: impl Fn(Unit) -> ClusterNodeName,
) -> ScheduledDomain {
    let mut scheduled = scheduled_with_rows(epoch, keeper);
    let parametrizer = scheduled
        .schedule
        .nodes
        .values_mut()
        .find(|node| node.kind() == ModelKind::Parametrizer)
        .assured("the test domain schedules its parametrizer");
    let Model::Parametrizer(declaration) = parametrizer.config.as_mut() else {
        panic!("a parametrizer node holds a parametrizer");
    };
    declaration.max_branches = max_branches;
    scheduled
}

/// A record moves its key and goes on while the node that keeps the key's state is out of reach.
/// Were the key forgotten meanwhile, that node could learn first that its former partition has lost
/// it, and would delete the only state of it. So the former partition keeps the key until the node
/// has confirmed where the key lies, and not merely until the node is back.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_the_forget_of_a_key_a_record_moves() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;

    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "a node out of reach holds back no takeover"
    );
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.reaches(&[&cluster.second]);
    moving.stays_while_a_follower_may_not_know_it(node).await;
    moving.moves_once_every_follower_knows_it(node).await;
}

/// No record comes for the key. Its new partition finds it in the catalog of the former one, takes
/// it over and waits in the same way, however often it looks.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_the_forget_of_a_key_its_partition_finds() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;

    node.take_keys_over(moving.claimant).await;
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "a node out of reach holds back no takeover"
    );
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.reaches(&[&cluster.second]);
    moving.moves_once_every_follower_knows_it(node).await;
}

/// The return of the node is enough for the former partition to forget the key. No record comes for
/// it then, and the partitions look at themselves only long after.
#[nervix_primitives::test]
async fn the_return_of_a_node_ends_the_wait_for_it() {
    let cluster = Cluster::start_in(runtime_looking_every(NO_MAINTENANCE_TICK)).await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    moving.stays_while_a_follower_may_not_know_it(node).await;

    node.runtime
        .start_parametrizer_partition_maintenance(&node.service(moving.claimant));
    cluster.reaches(&[&cluster.second]);
    let forgotten = timeout(HANG_GUARD, node.until_forgotten(moving.holder, &moving.key)).await;
    assert!(
        forgotten.is_ok(),
        "the partition learned at once that nobody holds the forget back any more"
    );
}

/// The former unit of a stateful node has a key's state until its new unit claims it, and the new one
/// can have a row of the key before the key itself moves. So the partition waits for a node that runs
/// either of them.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_the_forget_whichever_unit_of_the_key_it_runs() {
    for away in [Unit::partition(1), Unit::partition(5)] {
        let cluster = Cluster::start().await;
        let node = &cluster.node;
        cluster.reaches(&[&cluster.third]);
        let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
            scheduled_with_rows(epoch, |unit| {
                if unit == away {
                    cluster.second.name.clone()
                } else {
                    cluster.third.name.clone()
                }
            })
        })
        .await;

        node.place(&moving.key, at(2))
            .await
            .assured("a node out of reach holds back no record");
        moving.stays_while_a_follower_may_not_know_it(node).await;

        cluster.reaches(&[&cluster.second, &cluster.third]);
        moving.moves_once_every_follower_knows_it(node).await;
    }
}

/// A partition that starts again holds the key it took over, and no longer knows that the former
/// partition has yet to forget it. It finds the key in the catalog, and waits all the same. Until
/// then the branch does not end where it is now, or the former partition would give it back.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_the_forget_of_a_key_a_restarted_partition_holds() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    node.take_keys_over(moving.claimant).await;

    node.restart_partition(moving.claimant).await;
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the partition starts again with the key it took over"
    );
    moving.stays_while_a_follower_may_not_know_it(node).await;
    let ended = node
        .owner(moving.claimant, |owner| {
            owner.expire(lifetimes_after(at(1), 2))
        })
        .await;
    assert!(
        ended.is_none(),
        "the former partition still has the branch, and would give an ended one back"
    );

    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the node that keeps the key's state knows where the key lies"
    );
}

/// The node that takes a former partition over may have an older copy of its keys, which still names
/// one that the partition forgot. The partition keeps such a key, since it cannot tell whether its
/// new partition has it. So it is asked to forget the key once more. Otherwise the change would never
/// end.
#[nervix_primitives::test]
async fn a_former_partition_that_starts_from_an_older_copy_forgets_a_key_once_more() {
    let (node, moving) = KeyToMove::start().await;
    let before_the_forget = node.copy_registry(moving.holder).await;
    moving.moves_once_every_follower_knows_it(&node).await;

    node.keep_older_registry(moving.holder, before_the_forget)
        .await;
    node.restart_partition(moving.holder).await;
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "the older copy still names the key"
    );
    moving.moves_once_every_follower_knows_it(&node).await;
}

/// A former partition can start from such a copy without any schedule that tells of it, as when its
/// host loses power for a moment. Its owner tells every other node its complete table then. So the
/// new partition asks once more after that, and only then: a change can last for as long as one node
/// is away, and nobody else has news meanwhile.
#[nervix_primitives::test]
async fn a_former_partition_elsewhere_is_asked_again_once_its_owner_was_heard_from() {
    let moved = KeyFormerlyElsewhere::start().await;
    let former = &moved.former;
    moved.look_for_keys().await;
    assert_eq!(former.asked.load(Ordering::SeqCst), 1, "it has no key left");

    former.has_key.store(true, Ordering::SeqCst);
    moved.look_for_keys().await;
    assert_eq!(
        former.asked.load(Ordering::SeqCst),
        1,
        "nobody told this node of the key yet"
    );
    moved.hear_of_former_partition(2, Some(1)).await;
    moved.look_for_keys().await;
    assert!(
        !former.has_key.load(Ordering::SeqCst),
        "the partition was asked to forget the key it came back with"
    );
    assert_eq!(former.asked.load(Ordering::SeqCst), 2, "it has no key left");
    assert!(
        moved
            .cluster
            .node
            .holds(KeyFormerlyElsewhere::CLAIMANT, &moved.key)
            .await
    );
}

/// A schedule gives a former partition to another node, which can take a while to begin it. Until its
/// owner there was heard from, no question can find out what it has, and none is asked.
#[nervix_primitives::test]
async fn a_former_partition_that_moves_is_asked_again_once_its_next_owner_was_heard_from() {
    let moved = KeyFormerlyElsewhere::start().await;
    moved.look_for_keys().await;
    let next = &moved.cluster.third;
    let former = FormerPartitionElsewhere::run_by(next, &moved.key);
    former.has_key.store(true, Ordering::SeqCst);
    moved
        .run_former_partition_on(&changed_epoch(direct(4), direct(8)), next)
        .await;

    moved.look_for_keys().await;
    assert_eq!(
        former.asked.load(Ordering::SeqCst),
        0,
        "the partition's next owner has yet to begin"
    );
    moved.hear_of_former_partition(1, Some(1)).await;
    moved.look_for_keys().await;
    assert!(
        !former.has_key.load(Ordering::SeqCst),
        "the partition was asked to forget the key it came back with"
    );
    assert_eq!(former.asked.load(Ordering::SeqCst), 1, "it has no key left");
}

/// A schedule can give a former partition to another node while the answer of its last owner, that it
/// forgot the key, is still on its way. The next owner starts from an older copy that names the key
/// again, and the new partition reads which keys it has before that answer arrives. The answer is
/// about the last owner's copy alone, so the next owner is asked as well. Nobody else would ask it,
/// and the change of the count would never end.
#[nervix_primitives::test]
async fn a_former_partitions_next_owner_is_asked_too_when_its_last_one_answers_late() {
    let moved = KeyFormerlyElsewhere::start().await;
    moved.look_for_keys().await;
    let on_its_way = moved.ask_without_an_answer_yet().await;

    let next = &moved.cluster.third;
    let former = FormerPartitionElsewhere::run_by(next, &moved.key);
    former.has_key.store(true, Ordering::SeqCst);
    moved
        .run_former_partition_on(&changed_epoch(direct(4), direct(8)), next)
        .await;
    moved.hear_of_former_partition(1, Some(1)).await;
    moved.look_once().await;
    assert_eq!(
        former.asked.load(Ordering::SeqCst),
        1,
        "the new partition read which keys the next owner has"
    );

    drop(on_its_way);
    moved.look_for_keys().await;
    assert!(
        !former.has_key.load(Ordering::SeqCst),
        "the next owner was asked to forget the key it came back with"
    );
    assert_eq!(former.asked.load(Ordering::SeqCst), 1, "it has no key left");
}

/// Two partitions can have a copy of one key. One is the last that had it. The other one had it
/// before an earlier change, and starts again from a copy of that time. The new partition can find
/// that older copy while the last one's answer is still on its way. It has both forgotten, the older
/// one first. Nobody else would ask for it.
#[nervix_primitives::test]
async fn a_partition_with_an_older_copy_is_asked_too_while_another_has_yet_to_answer() {
    const EARLIER: Unit = Unit::partition(3);

    let moved = KeyFormerlyElsewhere::start().await;
    let node = &moved.cluster.node;
    moved.look_for_keys().await;
    let on_its_way = moved.ask_without_an_answer_yet().await;

    let earlier = FormerPartitionElsewhere::run_by(&moved.cluster.third, &moved.key);
    earlier.has_key.store(true, Ordering::SeqCst);
    let last_on_second = with_partition_on(
        scheduled(&changed_epoch(direct(4), direct(8))),
        KeyFormerlyElsewhere::HOLDER,
        moved.cluster.second.name.clone(),
    );
    node.apply(&with_partition_on(
        last_on_second,
        EARLIER,
        moved.cluster.third.name.clone(),
    ))
    .await;
    node.activate().await;
    moved.hear_of_partition(EARLIER, 1, Some(1)).await;
    moved.look_once().await;
    let owed = node
        .owner(KeyFormerlyElsewhere::CLAIMANT, |owner| {
            let owed = owner.table.owed_forget(&moved.key)?;
            Some(owed.holders.clone())
        })
        .await;
    assert_eq!(
        owed,
        Some(vec![EARLIER, KeyFormerlyElsewhere::HOLDER]),
        "both have yet to forget the key, and the older copy goes first"
    );

    drop(on_its_way);
    moved.look_for_keys().await;
    assert!(
        !earlier.has_key.load(Ordering::SeqCst),
        "the partition was asked to forget the older copy"
    );
    let settled = node
        .owner(KeyFormerlyElsewhere::CLAIMANT, |owner| {
            owner.table.owed_forget(&moved.key).is_none()
        })
        .await;
    assert!(settled, "no partition has a copy left");
}

/// The key can have ended in its new partition by then. It must not begin again there with its old
/// activity, because it could take the place of a branch in use. So the new partition only has it
/// forgotten where it came back, and asks for that until it is done.
#[nervix_primitives::test]
async fn a_key_that_ended_is_only_forgotten_where_it_came_back() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    let before_the_forget = node.copy_registry(moving.holder).await;
    cluster.reaches(&[&cluster.second]);
    moving.moves_once_every_follower_knows_it(node).await;
    node.owner(moving.claimant, |owner| {
        owner
            .expire(lifetimes_after(at(1), 2))
            .assured("no other partition has the idle key, so it can leave");
    })
    .await;

    cluster.reaches(&[]);
    node.keep_older_registry(moving.holder, before_the_forget)
        .await;
    node.restart_partition_alone(moving.holder).await;
    node.take_keys_over(moving.claimant).await;
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "a node with state of the key may not know yet that it left its new partition"
    );
    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(moving.claimant).await;
    for unit in [moving.holder, moving.claimant] {
        assert!(
            !node.holds(unit, &moving.key).await,
            "a key that ended does not begin again"
        );
    }
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "no partition holds a key to move"
    );
}

/// A node builds the partitions of the next count before it goes by them. If it fails to change
/// after that, it goes on with the count before and can take new keys. So what its next partitions
/// said until then does not tell which keys they will have. The new partition of such a key takes it
/// over once the node has changed after all.
#[nervix_primitives::test]
async fn a_key_moves_that_began_after_its_node_failed_to_change_the_count() {
    let cluster = Cluster::start().await;
    cluster.reaches(&[&cluster.second]);
    let node = &cluster.node;
    let former = TestNode::start().await;
    cluster
        .second
        .transport
        .register_handler::<BranchClaimRequest, _, _>({
            let runtime = former.runtime.clone();
            move |_context, BranchClaimRequest(request)| {
                let runtime = runtime.clone();
                async move {
                    PartitionTransitionResponse {
                        result: runtime.answer_partition_transition(request).await,
                    }
                }
            }
        })
        .assured("the node hears claimants in this one place");
    let (from, to) = (direct(4), direct(8));
    let (holder, claimant) = (Unit::partition(1), Unit::partition(5));
    let key = moved_tenants(from, holder, to, claimant)
        .next()
        .assured("some tenant of ten thousand moves between the two partitions");
    let elsewhere = |epoch: &ParametrizerPartitionEpoch| {
        with_partition_on(scheduled(epoch), holder, cluster.second.name.clone())
    };
    let (before, after) = (first_epoch(from), changed_epoch(from, to));
    node.apply(&elsewhere(&before)).await;
    former.apply(&scheduled(&before)).await;

    let running = former
        .runtime
        .snapshot_parametrizer_partition_services(&domain("default"));
    let after_schedule = scheduled(&after);
    former
        .runtime
        .install_schedule_state_identities(&after_schedule);
    let revision = ExecutionRevision::from_scheduled(&after_schedule)
        .assured("the change forms a complete revision");
    former
        .runtime
        .install_parametrizer_partitions(&domain("default"), &revision, &local())
        .await
        .assured("the node builds the partitions of the change");
    former.end_maintenance();
    node.apply(&elsewhere(&after)).await;
    node.activate().await;
    let table_of_former = TestBranchPartition {
        service: node.service(holder),
    };
    table_of_former
        .receive_complete_table(1, None::<(BranchKey, u64)>)
        .await;
    node.take_keys_over(claimant).await;

    former
        .runtime
        .restore_parametrizer_partition_services(&domain("default"), running)
        .await;
    let lifetime = former
        .place(&key, at(1))
        .await
        .assured("the node still goes by the count before");
    former.apply(&scheduled(&after)).await;
    former.activate().await;
    assert!(former.holds(holder, &key).await, "the key has yet to move");
    table_of_former
        .receive_complete_table(2, [(key.clone(), lifetime)])
        .await;
    for _ in 0..3 {
        node.take_keys_over(claimant).await;
    }
    assert!(
        node.holds(claimant, &key).await,
        "the new partition took the key over"
    );
    assert!(
        !former.holds(holder, &key).await,
        "the former partition was told where the key lies"
    );
}

/// A new partition asks each former one for its keys. One whose node is out of reach answers
/// nothing for as long as that lasts. The keys of the others move all the same.
#[nervix_primitives::test]
async fn a_former_partition_out_of_reach_keeps_no_key_of_another_one_from_moving() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        with_partition_on(
            scheduled(epoch),
            Unit::partition(0),
            cluster.second.name.clone(),
        )
    })
    .await;
    moving.moves_once_every_follower_knows_it(node).await;
}

/// A partition that starts again keeps each of its keys until it has asked whether the key's former
/// partition still has it. While one of those is out of reach, only the keys that lay there stay.
#[nervix_primitives::test]
async fn a_former_partition_out_of_reach_keeps_only_its_own_keys_in_a_restarted_one() {
    let cluster = Cluster::start().await;
    cluster.reaches(&[&cluster.second]);
    let node = &cluster.node;
    let (from, to) = (direct(8), direct(2));
    let (elsewhere, here) = (Unit::partition(3), Unit::partition(5));
    let claimant = Unit::partition(1);
    let lay_in = |former| {
        moved_tenants(from, former, to, claimant)
            .next()
            .assured("some tenant of ten thousand moves between the two partitions")
    };
    let (lay_elsewhere, lay_here) = (lay_in(elsewhere), lay_in(here));
    FormerPartitionElsewhere::run_by(&cluster.second, &lay_elsewhere);
    for epoch in [first_epoch(from), changed_epoch(from, to)] {
        let scheduled =
            with_partition_on(scheduled(&epoch), elsewhere, cluster.second.name.clone());
        node.apply(&scheduled).await;
    }
    node.activate().await;
    for key in [&lay_elsewhere, &lay_here] {
        node.place(key, at(1))
            .await
            .assured("a key that no partition has gets its place at once");
    }

    cluster.reaches(&[]);
    node.save_and_restart_partition(claimant).await;
    let idle = lifetimes_after(at(1), 2);
    node.owner(claimant, |owner| {
        assert!(
            owner.expire(idle).is_none(),
            "the partition has yet to ask which keys the others still have"
        );
    })
    .await;
    node.take_keys_over(claimant).await;
    node.owner(claimant, |owner| {
        owner
            .expire(idle)
            .assured("no other partition has the idle key, so it can leave");
        assert!(!owner.registry.contains_key(&lay_here));
        assert!(
            owner.registry.contains_key(&lay_elsewhere),
            "the partition out of reach may still have the key"
        );
    })
    .await;

    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(claimant).await;
    node.owner(claimant, |owner| {
        owner
            .expire(idle)
            .assured("no other partition has the idle key, so it can leave");
        assert!(!owner.registry.contains_key(&lay_elsewhere));
    })
    .await;
}

/// What is stored of a former partition records which of its keys it already gave away to a
/// claimant. After a restart that given-away key stays pinned outside the partition's share, so the
/// partition keeps its two own keys until a third own key arrives and ends the least recently
/// active one — never the key it gave away.
#[nervix_primitives::test]
async fn a_restarted_partition_of_a_grown_topic_ends_its_oldest_key_first() {
    let node = TestNode::start().await;
    let schedule = |epoch: &ParametrizerPartitionEpoch| {
        scheduled_with_room_for(nonzero!(16u64), epoch, |_| local())
    };
    let before = first_epoch(inherited(4));
    node.apply(&schedule(&before)).await;
    let oldest = inherited_tenant("oldest", 1, &before);
    node.place(&oldest, at(0))
        .await
        .assured("the partition places a key of its own");
    let moving = KeyToMove::start_inherited_on(&node, schedule).await;
    let asked = node.ask(moving.release()).await;
    assert!(
        matches!(
            asked,
            Ok(PartitionTransitionAnswer::Claim(
                PartitionClaimOutcome::Released { .. }
            ))
        ),
        "the partition gives the key to the one that asks, found {asked:?}"
    );
    let newest = inherited_tenant("newest", 1, &moving.epoch);
    node.place(&newest, at(2))
        .await
        .assured("the partition has room for two keys besides the one it gives away");

    node.save_and_restart_partition(moving.holder).await;
    for key in [&oldest, &moving.key, &newest] {
        assert!(
            node.holds(moving.holder, key).await,
            "the given-away key stays outside the partition's share of two own keys"
        );
    }
    let third = inherited_tenant("third", 1, &moving.epoch);
    node.place(&third, at(3))
        .await
        .assured("a third own key takes the place of the oldest own key");
    assert!(
        !node.holds(moving.holder, &oldest).await,
        "two own keys are the partition's share"
    );
    for key in [&moving.key, &newest, &third] {
        assert!(
            node.holds(moving.holder, key).await,
            "the given-away key and the two newer own keys stay"
        );
    }
}

/// A partition that gave a key away while the node with the key's state is out of reach, and has as
/// many keys of its own as its share allows.
struct FullFormerPartition {
    moving: KeyToMove,
    /// The partition's own keys, the least recently active first.
    own: [BranchKey; 2],
    /// Another key of the partition, which it does not hold yet.
    arriving: BranchKey,
}

impl FullFormerPartition {
    /// Has partition 1 give a key to partition 5. The key is the least recently active one of
    /// partition 1 if `moving_is_oldest`, and otherwise the second least.
    async fn start(cluster: &Cluster, moving_is_oldest: bool) -> Self {
        let node = &cluster.node;
        let moves = if moving_is_oldest {
            [(1, 5), (1, 1)]
        } else {
            [(1, 1), (1, 5)]
        };
        let [oldest, next] = KeyToMove::start_on(node, moves, |epoch| {
            scheduled_with_room_for(nonzero!(16u64), epoch, |_| cluster.second.name.clone())
        })
        .await;
        let (moving, first) = if moving_is_oldest {
            (oldest, next.key)
        } else {
            (next, oldest.key)
        };
        node.place(&moving.key, at(2))
            .await
            .assured("a node out of reach holds back no record");
        let mut staying = moved_tenants(direct(4), moving.holder, direct(8), moving.holder).skip(1);
        let mut stays = || {
            staying
                .next()
                .assured("more than three tenants of ten thousand stay in the partition")
        };
        let (second, arriving) = (stays(), stays());
        node.place(&second, at(3))
            .await
            .assured("the partition has room for two keys besides the one it gave away");
        Self {
            moving,
            own: [first, second],
            arriving,
        }
    }
}

/// A former partition that starts again still has the keys it gave away, and no longer knows that
/// it gave them away. If they counted among its own, a full partition would end a live branch of
/// its own for each of them.
#[nervix_primitives::test]
async fn a_restarted_former_partition_has_room_for_all_its_own_keys() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let full = FullFormerPartition::start(&cluster, false).await;

    node.save_and_restart_partition(full.moving.holder).await;

    for key in &full.own {
        assert!(
            node.holds(full.moving.holder, key).await,
            "two keys of its own are the partition's share"
        );
    }
}

/// The key that a former partition gave away can be the least recently active one it still has. If
/// it made room there, the node out of reach could find the key in no partition once it is back,
/// and would delete the only state of it. That holds for a partition that starts again as well.
#[nervix_primitives::test]
async fn a_restarted_former_partition_keeps_a_key_it_gave_away_though_it_is_full() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let full = FullFormerPartition::start(&cluster, true).await;
    let FullFormerPartition { moving, .. } = &full;

    node.save_and_restart_partition(moving.holder).await;
    moving.stays_while_a_follower_may_not_know_it(node).await;

    node.place(&full.arriving, at(4))
        .await
        .assured("a full partition makes room for a new key");
    let [first, second] = &full.own;
    assert!(
        !node.holds(moving.holder, first).await,
        "the least recent of the partition's own keys makes room"
    );
    assert!(node.holds(moving.holder, second).await);
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the node that keeps the key's state knows where the key lies"
    );
}

/// A partition that starts again does not know which of its keys their former partition still has.
/// If one of those left, the former partition would give it back later, with its old activity and
/// in the place of a newer branch. So none leaves before the partition has asked, whether for want
/// of room or because it is idle. A key that arrives meanwhile leaves for a newer one as ever, or the
/// partition would grow with each of them. Once it has asked, only the keys that are still waited
/// for stay.
#[nervix_primitives::test]
async fn a_restarted_partition_ends_no_key_that_its_former_partition_may_still_have() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_room_for(nonzero!(8u64), epoch, |_| cluster.second.name.clone())
    })
    .await;
    let mut arriving = moved_tenants(direct(4), moving.holder, direct(8), moving.claimant).skip(1);
    let mut arrives = || {
        arriving
            .next()
            .assured("more than four tenants of ten thousand lie in the partition")
    };
    let (second, third, fourth) = (arrives(), arrives(), arrives());
    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    node.place(&second, at(3))
        .await
        .assured("a key has its place at once, though the partition is full");

    node.save_and_restart_partition(moving.claimant).await;
    let ended = node
        .owner(moving.claimant, |owner| {
            owner.expire(lifetimes_after(at(1), 2))
        })
        .await;
    assert!(
        ended.is_none(),
        "the partition has yet to ask which keys another one still has"
    );
    for (key, accepted_at) in [(&third, at(4)), (&fourth, at(5))] {
        node.place(key, accepted_at)
            .await
            .assured("a key has its place at once, though the partition is full");
    }
    for key in [&moving.key, &second, &fourth] {
        assert!(
            node.holds(moving.claimant, key).await,
            "the partition has yet to ask which keys another one still has"
        );
    }
    assert!(
        !node.holds(moving.claimant, &third).await,
        "the partition asked for this key itself, so it knows that no other one has it"
    );

    moving.stays_while_a_follower_may_not_know_it(node).await;
    node.owner(moving.claimant, |owner| {
        owner
            .trim_to_limit(None)
            .assured("the partition holds more than its share");
        assert!(
            owner.registry.contains_key(&moving.key),
            "the former partition still has the key"
        );
        assert!(
            !owner.registry.contains_key(&second),
            "no other partition has the key, so it can make room"
        );
    })
    .await;

    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the node that keeps the key's state knows where the key lies"
    );
    node.owner(moving.claimant, |owner| {
        owner
            .trim_to_limit(None)
            .assured("the partition holds more than its share");
        assert_eq!(owner.registry.len(), 1, "one key is the partition's share");
        assert!(owner.registry.contains_key(&fourth));
    })
    .await;
}

/// A key can stay with its former partition for long before the new one can take it over, as one does
/// while the former partition rests for a move. A partition that started again has asked about all of
/// its other keys by then. So that one key does not keep the idle ones among them from leaving.
#[nervix_primitives::test]
async fn a_key_yet_to_be_taken_over_keeps_no_other_one_in_a_restarted_partition() {
    let (node, moving) = KeyToMove::start().await;
    let arrived = moved_tenants(direct(4), moving.holder, direct(8), moving.claimant)
        .nth(1)
        .assured("more than one tenant of ten thousand lies in the partition");
    node.place(&arrived, at(2))
        .await
        .assured("a key that no partition has gets its place at once");
    node.save_and_restart_partition(moving.claimant).await;

    let former = node.service(moving.holder);
    let planned_move = nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
        named("node-2"),
        1,
        1,
    ));
    former.freeze.insert(planned_move.clone());
    assert!(
        former.freeze.mark_copied(&planned_move),
        "the move has begun"
    );
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.claimant, &moving.key).await,
        "a partition that rests for a move gives no key away"
    );
    node.owner(moving.claimant, |owner| {
        owner
            .expire(lifetimes_after(at(2), 2))
            .assured("no other partition has the idle key, so it can leave");
        assert!(!owner.registry.contains_key(&arrived));
    })
    .await;

    former.freeze.remove(&planned_move);
    node.take_keys_over(moving.claimant).await;
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the partition asks for the key again"
    );
}

/// A former partition keeps a key it gave away until every node with state of the key knows its new
/// place, which can take as long as one of them is out of reach. The key lives in its new partition
/// meanwhile, so it counts there alone, and also once the former partition started again.
#[nervix_primitives::test]
async fn a_moving_key_counts_only_in_the_partition_it_lives_in() {
    let (node, moving) = KeyToMove::start().await;
    assert_eq!(node.reported_branches(), 1, "the key begins where it was");

    // The new partition asks again when it never received the answer.
    for _ in 0..2 {
        node.ask(moving.release())
            .await
            .assured("the former partition gives the key away");
        assert_eq!(
            node.reported_branches(),
            0,
            "the former partition gave the key away"
        );
    }
    node.restart_partition(moving.holder).await;
    assert!(
        node.holds(moving.holder, &moving.key).await,
        "the former partition keeps the key until it is asked to forget it"
    );
    assert_eq!(
        node.reported_branches(),
        0,
        "a former partition that starts again does not take the key for its own"
    );

    node.place(&moving.key, at(2))
        .await
        .assured("the new partition takes the key over");
    node.take_keys_over(moving.claimant).await;
    assert!(!node.holds(moving.holder, &moving.key).await);
    assert_eq!(
        node.reported_branches(),
        1,
        "the key lives in its new partition"
    );
}

/// Older records of a key can still arrive in the former partition of a grown topic, which takes none
/// of them before it has forgotten the key. If that waited for the node out of reach, so would the
/// record and everything its reader took after it. So it waits for the nodes within reach alone.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_no_older_record_of_an_inherited_key() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let moving = KeyToMove::start_inherited_on(node, |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    let moved = node
        .place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record of the new partition");

    let begun = node
        .place(&moving.named_by_an_older_record(), at(3))
        .await
        .assured("a node out of reach holds back no record of the former partition either");
    assert_ne!(begun, moved, "the record begins a branch where it arrives");
}

/// A node that could not build its graphs answers that it has no table, and no record waits for it.
/// It may still have the key's state in its store, and it reads that once it runs graphs.
#[nervix_primitives::test]
async fn a_node_that_runs_no_graph_holds_back_the_forget_of_a_key_it_has_state_of() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    cluster.second.runs_graphs.store(false, Ordering::SeqCst);
    cluster.reaches(&[&cluster.second]);
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;

    node.place(&moving.key, at(2))
        .await
        .assured("a node without graphs holds back no record");
    node.take_keys_over(moving.claimant).await;
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.second.runs_graphs.store(true, Ordering::SeqCst);
    moving.moves_once_every_follower_knows_it(node).await;
}

/// The node out of reach runs the former and the new unit of one key, and neither of the other. The
/// key it has no state of is forgotten at once.
#[nervix_primitives::test]
async fn a_node_out_of_reach_holds_back_no_key_it_has_no_state_of() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    cluster.reaches(&[&cluster.third]);
    let away = [Unit::partition(1), Unit::partition(5)];
    let [kept_away, kept_in_reach] = KeyToMove::start_on(node, [(1, 5), (2, 6)], |epoch| {
        scheduled_with_rows(epoch, |unit| {
            if away.contains(&unit) {
                cluster.second.name.clone()
            } else {
                cluster.third.name.clone()
            }
        })
    })
    .await;

    for moving in [&kept_away, &kept_in_reach] {
        node.place(&moving.key, at(2))
            .await
            .assured("a node out of reach holds back no record");
    }

    node.take_keys_over(kept_in_reach.claimant).await;
    assert!(
        !node.holds(kept_in_reach.holder, &kept_in_reach.key).await,
        "every node with state of the key knows where it lies"
    );
    kept_away.stays_while_a_follower_may_not_know_it(node).await;
}

/// Neither an entry point that follows a partition nor a node that runs parts without state has
/// anything of the key to lose, so nobody waits for them.
#[nervix_primitives::test]
async fn a_node_without_state_of_the_key_holds_back_no_forget() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    cluster.reaches(&[&cluster.second]);
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        let third = cluster.third.name.clone();
        let events =
            tenant_relay("tenant_events", epoch, None).placed_on(Some(third.clone()), vec![third]);
        let rows = tenant_rows(epoch, |_| cluster.second.name.clone());
        scheduled_with(epoch, vec![events, rows])
    })
    .await;
    node.owner(moving.claimant, |owner| {
        owner.followers.enroll(&named("node-4"));
    })
    .await;

    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");

    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the node that keeps the key's state knows where the key lies"
    );
}

/// The node that kept the key's state is gone for good, so the schedule gives its units to another
/// one. The partition waits for that node from then on, and no longer for the one that is gone.
#[nervix_primitives::test]
async fn the_schedule_that_replaces_a_node_ends_the_wait_for_it() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    cluster.reaches(&[&cluster.third]);
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    moving.stays_while_a_follower_may_not_know_it(node).await;

    node.apply(&scheduled_with_rows(&moving.epoch, |_| {
        cluster.third.name.clone()
    }))
    .await;

    moving.moves_once_every_follower_knows_it(node).await;
}

/// A schedule gives the key's state to a node that is out of reach before the key is taken over.
/// The partition stays where it is, and waits for that node all the same.
#[nervix_primitives::test]
async fn the_schedule_that_gives_a_node_state_begins_the_wait_for_it() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    cluster.reaches(&[&cluster.third]);
    let [moving] = KeyToMove::start_on(node, [(1, 5)], |epoch| {
        scheduled_with_rows(epoch, |_| cluster.third.name.clone())
    })
    .await;
    node.apply(&scheduled_with_rows(&moving.epoch, |_| {
        cluster.second.name.clone()
    }))
    .await;

    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.reaches(&[&cluster.second, &cluster.third]);
    moving.moves_once_every_follower_knows_it(node).await;
}
