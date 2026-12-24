//! Whom a partition waits for before it has another one forget a key it took over.
//!
//! Layer: test harness.
//! - **Owns.** The claims that a former partition keeps a key until every node that runs a part
//!   with state of the key confirmed a table that names the key in its new partition, whatever took
//!   the key over; that a partition which starts again meanwhile keeps the key and still has it
//!   forgotten; that such a node holds back nothing else in the new partition, neither a record nor a
//!   takeover, nor a key it has no state of; that an older record which still arrives in the former
//!   partition waits for the forget; that a node without state of the key holds nothing back; and
//!   that the schedule which replaces such a node names whom the partition waits for from then on.
//! - **Depends on.** The production schedule application and partition owner services of one node,
//!   and the transports of two more.
//! - **Must not know.** How a node tells from its tables that a key's state may go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{BranchPublicationResponse, Transport};
use nervix_models::{
    MaterializedRelayState, NodeEndpoint, NodeSchedule, ParametrizerPartitionEpoch, ScheduledDomain,
};
use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

use super::{
    tests::at,
    transition_tests::{
        KeyToMove, TestNode, lifetimes_after, local, scheduled_with, takes_the_table_of,
        tenant_relay,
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

/// The node under test, which owns every partition, and two more nodes of its cluster. Both are out
/// of its reach at first.
struct Cluster {
    node: TestNode,
    second: OtherNode,
    third: OtherNode,
}

impl Cluster {
    async fn start() -> Self {
        let authority = TestCertificateAuthority::generate();
        let transport = authority.interconnect("test", &local()).await;
        Self {
            node: TestNode::start_over(transport).await,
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
    /// Starts partition `unit` again from the registry its owner stored, as this node does when it
    /// runs again. Whatever else the owner knew is gone.
    async fn restart_partition(&self, unit: Unit) {
        let partition = partition_key(&self.service(unit).subject);
        self.runtime
            .inner
            .parametrizer_partitions
            .remove(&partition);
        let revision = self
            .runtime
            .inner
            .executions
            .get(&domain("default"))
            .assured("this node runs the domain")
            .revision
            .clone();
        self.runtime
            .install_parametrizer_partitions(&domain("default"), &revision, &local())
            .await
            .assured("this node installs the partition again");
        self.end_maintenance();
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

/// No catalog can name the partition an inherited key goes to before a record shows it. Once a
/// partition gave the key to another one, its catalog does, and that one finds it there when it
/// starts again before the key was forgotten. Nothing else would tell it, and the former branch,
/// which never ends by itself, would hold the change open for ever.
#[nervix_primitives::test]
async fn a_restarted_partition_still_has_an_inherited_key_forgotten() {
    let cluster = Cluster::start().await;
    let node = &cluster.node;
    let moving = KeyToMove::start_inherited_on(node, |epoch| {
        scheduled_with_rows(epoch, |_| cluster.second.name.clone())
    })
    .await;
    node.place(&moving.key, at(2))
        .await
        .assured("a node out of reach holds back no record");
    moving.stays_while_a_follower_may_not_know_it(node).await;

    node.restart_partition(moving.claimant).await;
    assert!(
        node.holds(moving.claimant, &moving.key).await,
        "the partition starts again with the key it took over"
    );
    moving.stays_while_a_follower_may_not_know_it(node).await;

    cluster.reaches(&[&cluster.second]);
    node.take_keys_over(moving.claimant).await;
    assert!(
        !node.holds(moving.holder, &moving.key).await,
        "the node that keeps the key's state knows where the key lies"
    );
    node.report(moving.claimant, &moving.key, at(3)).await;
    assert_eq!(
        node.pending(&moving.epoch),
        0,
        "no partition holds a key to move"
    );
}

/// Older records of a key can still arrive in the former partition of a grown topic. One that began
/// a branch there while the former branch waits to be forgotten would put another lifetime of the key
/// in its place, and the node out of reach would drop the state it has. So the record waits as well,
/// and begins its branch once that node knows where the key lies.
#[nervix_primitives::test]
async fn an_older_record_of_an_inherited_key_waits_until_its_former_partition_forgot_the_key() {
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
    moving.stays_while_a_follower_may_not_know_it(node).await;

    let older = moving.named_by_an_older_record();
    let refused = node
        .place(&older, at(3))
        .await
        .expect_err("the former branch would give way to another lifetime of the key");
    assert!(
        matches!(
            refused.current_context(),
            BranchOwnershipError::Refused(RemoteOperationFailure::NotReady { .. })
        ),
        "the entry point asks again: {refused:?}"
    );

    cluster.reaches(&[&cluster.second]);
    moving.moves_once_every_follower_knows_it(node).await;
    let begun = node
        .place(&older, at(3))
        .await
        .assured("the record begins a branch where it arrives");
    assert_ne!(begun, moved, "the branch that moved is not begun twice");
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
