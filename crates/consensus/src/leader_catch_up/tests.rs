//! A leader's catch-up with its log, against scripted observations and a running Raft.
//!
//! Outside the layer order: a harness.
//! - **Owns.** The rule's cases, every ending of the wait, and the wait of a node that Raft elects,
//!   or lets resume its tenure, before it applied the end of its log.
//! - **Depends on.** The production wait, OpenRaft, the consensus store and the application hold.
//! - **Must not know.** Licensing, graph Models or network timing.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::StdArc,
    task::consume_budget,
    time::{sleep, timeout},
};
use openraft::{
    RaftNetworkFactory,
    entry::RaftEntry as _,
    storage::RaftLogStorageExt,
    type_config::alias::{EntryOf, LeaderIdOf},
    vote::RaftLeaderIdExt,
};

use super::*;
use crate::{
    ConsensusCommand, LicensingEnvironment, LicensingWrite, Node, RaftOperationSettings,
    RaftRetentionSettings, StorageFault, VoteOf, application_hold::ApplicationHold,
    lease_refusal::NamedWrite,
};

/// How long a test waits for a step Raft takes on its own, such as an election.
const RAFT_STEP: Duration = Duration::from_secs(10);

/// The index of the licensing entry a held node's log ends with.
const HELD_ENTRY: u64 = 2;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

fn tenure(leader: &str, term: u64) -> LeaderTenure {
    LeaderTenure {
        leader_id: node(leader),
        term,
    }
}

/// The position of the entry `leader` wrote in `term` at `index`.
fn position(leader: &str, term: u64, index: u64) -> LogIdOf {
    let leader = <LeaderIdOf<TypeConfig> as RaftLeaderIdExt>::new_committed(term, node(leader));
    LogIdOf::new(leader, index)
}

fn opened_at(last: Option<LogIdOf>) -> OpenedLog {
    OpenedLog { last }
}

#[test]
fn a_tenure_precedes_exactly_what_a_later_leadership_wrote() {
    let led = tenure("node-2", 5);
    for written in [
        position("node-3", 4, 9),
        position("node-2", 4, 9),
        // The leader it replaced in its own term.
        position("node-1", 5, 10),
        position("node-2", 5, 11),
    ] {
        assert!(
            !led.precedes(&written),
            "{written:?} is not a later leadership's"
        );
    }
    for written in [
        // The leader that replaced it in its own term.
        position("node-3", 5, 12),
        position("node-1", 6, 13),
        // The same node, elected again.
        position("node-2", 6, 13),
    ] {
        assert!(
            led.precedes(&written),
            "{written:?} is a later leadership's"
        );
    }
}

#[test]
fn a_state_applied_through_another_leaders_entry_has_not_caught_up() {
    let opened = opened_at(Some(position("node-1", 3, 7)));
    let led = tenure("node-2", 4);
    assert!(!opened.is_applied(&led, None));
    assert!(!opened.is_applied(&led, Some(&position("node-1", 3, 7))));
    // Another leader of the same term is another leader, and so is this node in an earlier term.
    assert!(!opened.is_applied(&led, Some(&position("node-1", 4, 8))));
    assert!(!opened.is_applied(&led, Some(&position("node-2", 2, 8))));
}

#[test]
fn a_state_applied_through_the_tenures_own_entry_has_caught_up() {
    let led = tenure("node-2", 4);
    let own_first = position("node-2", 4, 8);
    assert!(opened_at(None).is_applied(&led, Some(&own_first)));
    assert!(opened_at(Some(position("node-1", 3, 7))).is_applied(&led, Some(&own_first)));
}

#[test]
fn a_resumed_tenure_has_caught_up_once_it_applied_the_end_of_the_log_it_found() {
    let opened = opened_at(Some(position("node-2", 4, 9)));
    let resumed = tenure("node-2", 4);
    assert!(!opened.is_applied(&resumed, Some(&position("node-2", 4, 8))));
    assert!(opened.is_applied(&resumed, Some(&position("node-2", 4, 9))));
    assert!(opened.is_applied(&resumed, Some(&position("node-2", 4, 10))));
    // A later tenure of the same node writes a first entry of its own after that end.
    let later = tenure("node-2", 5);
    assert!(!opened.is_applied(&later, Some(&position("node-2", 4, 9))));
    assert!(opened.is_applied(&later, Some(&position("node-2", 5, 10))));
}

/// What a scripted node knows at one moment.
#[derive(Clone)]
struct Moment {
    applied: Option<LogIdOf>,
    leadership: Option<LeaderTenure>,
}

/// A node that moves from one moment to the next whenever the wait asks for a change, and whose
/// consensus stops after the last one.
struct Script {
    now: Moment,
    rest: std::vec::IntoIter<Moment>,
}

impl Script {
    fn new(moments: Vec<Moment>) -> Self {
        let mut rest = moments.into_iter();
        let Some(now) = rest.next() else {
            panic!("a script has a first moment");
        };
        Self { now, rest }
    }
}

impl CatchUpObservations for Script {
    fn applied(&self) -> Option<LogIdOf> {
        self.now.applied.clone()
    }

    fn leadership(&self) -> Option<LeaderTenure> {
        self.now.leadership.clone()
    }

    async fn changed(&mut self) -> bool {
        match self.rest.next() {
            Some(next) => {
                self.now = next;
                true
            }
            None => false,
        }
    }
}

fn moment(applied: LogIdOf, leadership: Option<LeaderTenure>) -> Moment {
    Moment {
        applied: Some(applied),
        leadership,
    }
}

/// How the wait of `node-2` ends over `moments`, after a log that ended with its predecessor's
/// entry, and how many of the moments it never reached.
async fn waited(moments: Vec<Moment>) -> (CatchUp, usize) {
    let mut script = Script::new(moments);
    let opened = opened_at(Some(position("node-1", 3, 7)));
    let ended = catch_up(&mut script, &node("node-2"), &opened).await;
    (ended, script.rest.len())
}

#[nervix_primitives::test]
async fn a_leader_that_caught_up_never_waits() {
    let led = tenure("node-2", 4);
    let applied = position("node-2", 4, 8);
    assert_eq!(
        waited(vec![moment(applied, Some(led.clone()))]).await,
        (CatchUp::CaughtUp(led), 0)
    );
}

#[nervix_primitives::test]
async fn a_leader_waits_until_it_applied_its_own_first_entry() {
    let led = tenure("node-2", 4);
    let predecessor = moment(position("node-1", 3, 6), Some(led.clone()));
    let last_of_predecessor = moment(position("node-1", 3, 7), Some(led.clone()));
    let own = moment(position("node-2", 4, 8), Some(led.clone()));
    let later = moment(position("node-2", 4, 9), Some(led.clone()));
    assert_eq!(
        waited(vec![predecessor, last_of_predecessor, own, later]).await,
        (CatchUp::CaughtUp(led), 1)
    );
}

#[nervix_primitives::test]
async fn a_node_that_does_not_lead_never_waits() {
    let applied = position("node-1", 3, 7);
    assert_eq!(
        waited(vec![moment(applied.clone(), Some(tenure("node-1", 3)))]).await,
        (
            CatchUp::NotLeading(LeadershipObservation::Leader(node("node-1"))),
            0
        )
    );
    assert_eq!(
        waited(vec![moment(applied, None)]).await,
        (CatchUp::NotLeading(LeadershipObservation::NoLeader), 0)
    );
}

#[nervix_primitives::test]
async fn a_leader_that_is_replaced_before_it_caught_up_names_its_successor() {
    let applied = position("node-1", 3, 7);
    let led = moment(applied.clone(), Some(tenure("node-2", 4)));
    assert_eq!(
        waited(vec![led, moment(applied, Some(tenure("node-3", 5)))]).await,
        (
            CatchUp::NotLeading(LeadershipObservation::Leader(node("node-3"))),
            0
        )
    );
}

#[nervix_primitives::test]
async fn a_tenure_that_ended_names_no_leader_while_none_is_known_or_this_node_leads_again() {
    let applied = position("node-1", 3, 7);
    let led = moment(applied.clone(), Some(tenure("node-2", 4)));
    assert_eq!(
        waited(vec![led.clone(), moment(applied.clone(), None)]).await,
        (CatchUp::NotLeading(LeadershipObservation::NoLeader), 0)
    );
    // What this node leads now is a later tenure, and nothing of the ended one is part of it, even
    // once the later one caught up.
    let again = moment(position("node-2", 6, 9), Some(tenure("node-2", 6)));
    assert_eq!(
        waited(vec![led, again]).await,
        (CatchUp::NotLeading(LeadershipObservation::NoLeader), 0)
    );
}

#[nervix_primitives::test]
async fn a_wait_ends_once_the_nodes_consensus_stopped() {
    let led = moment(position("node-1", 3, 7), Some(tenure("node-2", 4)));
    assert_eq!(
        waited(vec![led]).await,
        (CatchUp::NotLeading(LeadershipObservation::NoLeader), 0)
    );
}

/// The network of a node that is its cluster's only voter.
struct NoPeers;

impl RaftNetworkFactory<TypeConfig> for NoPeers {
    type Network = crate::NetworkClient<()>;

    async fn new_client(&mut self, _: ClusterNodeName, _: &Node) -> Self::Network {
        panic!("the only voter has no peer to reach")
    }
}

/// What the last entry of a [`HeldNode`]'s log writes.
fn held_write() -> NamedWrite {
    NamedWrite::Licensing(LicensingWrite::Trust)
}

/// `node-1`, the only voter of its cluster, on a log whose last entry is a licensing entry it holds
/// back once Raft hands it over to apply.
struct HeldNode {
    raft: NervixRaft,
    store: FjallStore,
    hold: ApplicationHold,
    opened: OpenedLog,
}

impl HeldNode {
    /// Starts on the log `leader` wrote in `term`: the membership, the leader's first entry and the
    /// licensing entry. Everything before the licensing entry is recorded as committed.
    async fn start_on_a_log_of(
        leader: &str,
        term: u64,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let hold = ApplicationHold::default();
        hold.arm(held_write());
        let mut store = FjallStore::from_database_with_test_hooks(
            crate::tests::temp_database(),
            nervix_execution::Executor::default(),
            StorageFault::default(),
            hold.clone(),
            RaftOperationSettings::default(),
            RaftRetentionSettings::default(),
            LicensingEnvironment::default(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Consensus),
        )
        .await?;
        let voter = node("node-1");
        let membership = openraft::Membership::new(
            vec![BTreeSet::from([voter.clone()])],
            BTreeMap::from([(voter.clone(), Node::new("127.0.0.1:1"))]),
        )?;
        let vote = VoteOf::new_committed(term, node(leader));
        RaftLogStorage::<TypeConfig>::save_vote(&mut store, &vote).await?;
        let entries = [
            EntryOf::<TypeConfig>::new_membership(position(leader, term, 0), membership),
            EntryOf::<TypeConfig>::new_blank(position(leader, term, 1)),
            EntryOf::<TypeConfig>::new_normal(
                position(leader, term, HELD_ENTRY),
                ConsensusCommand::InstallTrustDocuments {
                    documents: Vec::new(),
                },
            ),
        ];
        RaftLogStorageExt::<TypeConfig>::blocking_append(&mut store, entries).await?;
        let committed = position(leader, term, 1);
        RaftLogStorage::<TypeConfig>::save_committed(&mut store, Some(committed)).await?;
        let opened = OpenedLog::of(&store).await?;
        let raft = NervixRaft::new(
            voter,
            StdArc::new(crate::Config::default().validate()?),
            NoPeers,
            store.clone(),
            store.clone(),
        )
        .await?;
        Ok(Self {
            raft,
            store,
            hold,
            opened,
        })
    }

    /// The tenure `node-1` leads, in `term` or a later one, once it was handed the licensing entry.
    async fn leads_with_its_last_entry_held(
        &self,
        term: u64,
    ) -> Result<LeaderTenure, Box<dyn std::error::Error>> {
        let voter = node("node-1");
        let metrics = self
            .raft
            .wait(Some(RAFT_STEP))
            .metrics(
                |metrics| {
                    metrics.current_leader.as_ref() == Some(&voter) && metrics.current_term >= term
                },
                "the only voter leads",
            )
            .await?;
        timeout(RAFT_STEP, async {
            while !self.hold.holds(&held_write()) {
                consume_budget().await;
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .assured("the only voter commits its log and applies it up to the held entry");
        Ok(LeaderTenure::observed(&metrics).assured("the wait above ended with a leader"))
    }

    async fn caught_up(&self) -> CatchUp {
        let mut observations = NodeObservations::begin(&self.raft, &self.store);
        catch_up(&mut observations, &node("node-1"), &self.opened).await
    }

    /// The index the node's state was applied through.
    fn applied_index(&self) -> u64 {
        self.store
            .inner
            .last_applied()
            .assured("the node applied its committed entries before it started")
            .index
    }

    /// The node waits while it holds its last entry back, and caught up once it applied it.
    async fn catches_up_once_it_applied_the_held_entry(
        &self,
        led: LeaderTenure,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut waiting = std::pin::pin!(self.caught_up());
        assert!(
            futures_util::poll!(&mut waiting).is_pending(),
            "a leader waits while the end of its log is not applied"
        );
        assert!(self.applied_index() < HELD_ENTRY);
        self.hold.release();
        let ended = timeout(RAFT_STEP, waiting).await?;
        assert_eq!(ended, CatchUp::CaughtUp(led));
        assert!(self.applied_index() >= HELD_ENTRY);
        Ok(())
    }
}

#[nervix_primitives::test]
async fn an_elected_leader_catches_up_once_it_applied_what_its_predecessor_left()
-> Result<(), Box<dyn std::error::Error>> {
    let leader = HeldNode::start_on_a_log_of("node-2", 1).await?;
    let led = leader.leads_with_its_last_entry_held(2).await?;
    leader
        .catches_up_once_it_applied_the_held_entry(led)
        .await?;
    leader.raft.shutdown().await?;
    Ok(())
}

#[nervix_primitives::test]
async fn a_leader_that_resumes_its_tenure_catches_up_once_it_applied_the_end_of_its_log()
-> Result<(), Box<dyn std::error::Error>> {
    let leader = HeldNode::start_on_a_log_of("node-1", 2).await?;
    let led = leader.leads_with_its_last_entry_held(2).await?;
    assert_eq!(
        led,
        tenure("node-1", 2),
        "the node resumed the tenure it led"
    );
    let newest = leader.store.inner.last_applied();
    assert_eq!(
        newest,
        Some(position("node-1", 2, 1)),
        "the newest applied entry is already one the tenure wrote"
    );
    leader
        .catches_up_once_it_applied_the_held_entry(led)
        .await?;
    leader.raft.shutdown().await?;
    Ok(())
}

#[nervix_primitives::test]
async fn a_wait_ends_without_a_leader_once_the_nodes_consensus_stopped()
-> Result<(), Box<dyn std::error::Error>> {
    let leader = HeldNode::start_on_a_log_of("node-2", 1).await?;
    leader.leads_with_its_last_entry_held(2).await?;
    let mut waiting = std::pin::pin!(leader.caught_up());
    assert!(
        futures_util::poll!(&mut waiting).is_pending(),
        "a leader waits while the end of its log is not applied"
    );
    let stopping = {
        let raft = leader.raft.clone();
        nervix_primitives::task::spawn(async move { raft.shutdown().await })
    };
    let ended = timeout(RAFT_STEP, waiting).await?;
    assert_eq!(ended, CatchUp::NotLeading(LeadershipObservation::NoLeader));
    assert!(
        leader.applied_index() < HELD_ENTRY,
        "the wait ended with the node's consensus, not with what it waited for"
    );
    leader.hold.release();
    timeout(RAFT_STEP, stopping).await???;
    Ok(())
}
