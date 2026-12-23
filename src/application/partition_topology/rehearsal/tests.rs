//! Tests of the rounds of a rehearsal, through a cluster that takes as long as each test says.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of when a round fits, of what a round that does not fit leaves out, of the
//!   order and the overlap of its copies and of the units the nodes take over, of the room each node
//!   has for them, and of how the leader's readiness to commit bounds it.
//! - **Depends on.** The rounds under test and the paused clock.
//! - **Must not know.** The interconnect, the runtime or consensus.

use nervix_models::{ModelKind, ModelName, Unit};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::sleep,
};

use super::*;

/// How many captures every node but the leading `node-1` has room for.
const CAPTURES_AT_ONCE: usize = 2;

/// How one round of a scripted cluster goes.
#[derive(Clone, Copy)]
struct Round {
    /// How long it takes until the leader can commit.
    ready_after: Duration,
    deadline: Duration,
    records: Duration,
    /// How long a copy takes for a reader that gets the whole state.
    copy: Duration,
    /// How long it takes for one that gets an empty share.
    empty_copy: Duration,
    /// How long each other step takes through which a node takes a unit over.
    take_over: Duration,
    /// Whether the leader can still commit once every unit is taken over.
    commits_after: bool,
}

/// A round whose parts each fit the deadline.
const FITTING: Round = Round {
    ready_after: Duration::ZERO,
    deadline: Duration::from_secs(10),
    records: Duration::from_secs(1),
    copy: Duration::from_secs(1),
    empty_copy: Duration::from_secs(1),
    take_over: Duration::from_secs(1),
    commits_after: true,
};

/// What the cluster was asked to do, in seconds since the rehearsal began.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Asked {
    Records {
        at: u64,
        pushed_until: u64,
    },
    Copy {
        unit: Unit,
        whole: bool,
        from: u64,
        to: u64,
    },
    /// Every holder read one of this many shares of what it saved for the recipient.
    Shares {
        recipient: ClusterNodeName,
        of: u32,
        from: u64,
        to: u64,
    },
    Merge {
        node: ClusterNodeName,
        unit: Unit,
        from: u64,
        to: u64,
    },
    Record {
        node: ClusterNodeName,
        unit: Unit,
        from: u64,
        to: u64,
    },
}

/// The records asked for at `at`, whose rows are pushed on until `pushed_until`.
fn records(at: u64, pushed_until: u64) -> Asked {
    Asked::Records { at, pushed_until }
}

/// The copy of the whole state of `partition`, made from `from` to `to`.
fn copied(partition: u32, from: u64, to: u64) -> Asked {
    Asked::Copy {
        unit: Unit::partition(partition),
        whole: true,
        from,
        to,
    }
}

/// The copy of `partition` for a reader that gets an empty share, made from `from` to `to`.
fn emptied(partition: u32, from: u64, to: u64) -> Asked {
    Asked::Copy {
        unit: Unit::partition(partition),
        whole: false,
        from,
        to,
    }
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the test name is valid")
}

/// The shares the holders read for `recipient` from `from` to `to`.
fn shared(recipient: &str, from: u64, to: u64) -> Asked {
    Asked::Shares {
        recipient: node(recipient),
        of: 3,
        from,
        to,
    }
}

/// What `on` merged for `partition` from `from` to `to`.
fn merged(on: &str, partition: u32, from: u64, to: u64) -> Asked {
    Asked::Merge {
        node: node(on),
        unit: Unit::partition(partition),
        from,
        to,
    }
}

/// The record of `partition` that `on` wrote from `from` to `to`.
fn recorded(on: &str, partition: u32, from: u64, to: u64) -> Asked {
    Asked::Record {
        node: node(on),
        unit: Unit::partition(partition),
        from,
        to,
    }
}

struct ScriptedCluster {
    domain: DomainName,
    rounds: Vec<Round>,
    /// How many rounds began.
    begun: AtomicUsize,
    start: Instant,
    asked: mpsc::UnboundedSender<Asked>,
}

impl ScriptedCluster {
    fn round(&self) -> Round {
        self.rounds[self.begun.load(Ordering::SeqCst) - 1]
    }

    fn seconds(&self, at: Instant) -> u64 {
        at.duration_since(self.start).as_secs()
    }

    fn record(&self, asked: Asked) {
        self.asked.send(asked).expect("the test keeps the receiver");
    }

    /// Takes as long as one step of a take-over does, and returns when it began and ended.
    async fn take_over_step(&self) -> (u64, u64) {
        let from = self.seconds(Instant::now());
        sleep(self.round().take_over).await;
        (from, self.seconds(Instant::now()))
    }
}

impl RehearsalStage for ScriptedCluster {
    fn domain(&self) -> &DomainName {
        &self.domain
    }

    fn deadline(&self) -> Duration {
        self.round().deadline
    }

    async fn can_commit(&self) {
        self.begun.fetch_add(1, Ordering::SeqCst);
        sleep(self.round().ready_after).await;
    }

    fn commits_now(&self) -> bool {
        self.round().commits_after
    }

    async fn finish_records(&self, limit: Instant) {
        self.record(Asked::Records {
            at: self.seconds(Instant::now()),
            pushed_until: self.seconds(limit),
        });
        sleep(self.round().records).await;
    }

    fn captures_at_once(&self, owner: &ClusterNodeName) -> Option<usize> {
        if *owner == node("node-1") {
            return None;
        }
        Some(CAPTURES_AT_ONCE)
    }

    async fn copy_state(&self, copy: &UnitCopy, share: RehearsedShare) {
        let from = self.seconds(Instant::now());
        let (whole, takes) = match share {
            RehearsedShare::Whole => (true, self.round().copy),
            RehearsedShare::Empty => (false, self.round().empty_copy),
        };
        sleep(takes).await;
        self.record(Asked::Copy {
            unit: copy.unit.unit,
            whole,
            from,
            to: self.seconds(Instant::now()),
        });
    }

    async fn read_shares(&self, recipient: &ClusterNodeName, divided: &DividedState) {
        let (from, to) = self.take_over_step().await;
        self.record(Asked::Shares {
            recipient: recipient.clone(),
            of: divided.shares.get(),
            from,
            to,
        });
    }

    async fn merge_state(&self, node: &ClusterNodeName, unit: &NodeUnitRef) {
        let (from, to) = self.take_over_step().await;
        self.record(Asked::Merge {
            node: node.clone(),
            unit: unit.unit,
            from,
            to,
        });
    }

    async fn record_unit(&self, node: &ClusterNodeName, unit: &NodeUnitRef) {
        let (from, to) = self.take_over_step().await;
        self.record(Asked::Record {
            node: node.clone(),
            unit: unit.unit,
            from,
            to,
        });
    }
}

fn unit_of(partition: u32) -> NodeUnitRef {
    let node = NodeRef::new(
        ModelKind::Junction,
        ModelName::parse("route").expect("the test name is valid"),
    );
    NodeUnitRef::new(node, Unit::partition(partition))
}

/// The copy of `partition`, whose state `owner` saved.
fn copy_on(owner: &str, partition: u32) -> UnitCopy {
    UnitCopy {
        unit: unit_of(partition),
        owner: node(owner),
    }
}

/// The unit `partition`, which `node-3` hands over to `to` as it is.
fn moves(partition: u32, to: &str) -> TakenOverUnit {
    TakenOverUnit {
        unit: unit_of(partition),
        nodes: vec![node(to)],
        state: TakenOverState::Moved(copy_on("node-3", partition)),
    }
}

/// The unit `partition`, whose state each of `nodes` merges from one share of every running unit.
fn merges(partition: u32, nodes: &[&str]) -> TakenOverUnit {
    TakenOverUnit {
        unit: unit_of(partition),
        nodes: nodes.iter().map(|name| node(name)).collect(),
        state: TakenOverState::Merged(Arc::new(DividedState {
            holders: BTreeMap::from([(node("node-1"), vec![unit_of(0)])]),
            shares: std::num::NonZeroU32::new(3).expect("three is not zero"),
        })),
    }
}

/// `readers` readers that go through `copies`.
fn read_by(readers: u32, copies: Vec<UnitCopy>) -> CopyChain {
    CopyChain {
        copies,
        readers: std::num::NonZeroU32::new(readers).expect("the test names a reader"),
    }
}

/// One reader that goes through the state `node-1` saved of `partitions`.
fn chain(partitions: &[u32]) -> CopyChain {
    let copies = partitions
        .iter()
        .map(|partition| copy_on("node-1", *partition));
    read_by(1, copies.collect())
}

fn phase(chains: Vec<CopyChain>) -> CopyPhase {
    CopyPhase { chains }
}

/// Rehearses `copies` through `rounds` until a round fits, for a handoff that no node takes a unit
/// over in. Returns what the cluster was asked for, ordered by round, and how many seconds the
/// rehearsal took.
async fn rehearse(rounds: Vec<Round>, copies: &[CopyPhase]) -> (Vec<Asked>, u64) {
    rehearse_handoff(rounds, copies, &[]).await
}

/// The same for a handoff in which the nodes take `taken_over` over.
async fn rehearse_handoff(
    rounds: Vec<Round>,
    copies: &[CopyPhase],
    taken_over: &[TakenOverUnit],
) -> (Vec<Asked>, u64) {
    let scripted = rounds.len();
    let (asked, mut asking) = mpsc::unbounded_channel();
    let cluster = ScriptedCluster {
        domain: DomainName::parse("rehearsed").expect("the test name is valid"),
        rounds,
        begun: AtomicUsize::new(0),
        start: Instant::now(),
        asked,
    };
    until_a_round_fits(&cluster, copies, taken_over).await;
    assert_eq!(
        cluster.begun.load(Ordering::SeqCst),
        scripted,
        "the rehearsal ends with the last scripted round and not before"
    );
    let mut seen = Vec::new();
    while let Ok(asked) = asking.try_recv() {
        seen.push(asked);
    }
    (seen, cluster.start.elapsed().as_secs())
}

/// A publication gives its drain and its handoff the whole deadline each, so a round fits although
/// both together take longer than one deadline.
#[nervix_primitives::test(start_paused = true)]
async fn each_part_of_a_round_has_the_whole_deadline() {
    let round = Round {
        records: Duration::from_secs(8),
        copy: Duration::from_secs(4),
        ..FITTING
    };
    let copies = [phase(vec![chain(&[0])]), phase(vec![chain(&[0])])];

    let (asked, took) = rehearse(vec![round], &copies).await;

    assert_eq!(
        asked,
        [records(0, 10), copied(0, 8, 12), copied(0, 12, 16),]
    );
    assert_eq!(took, 16);
}

/// The nodes are waited for beyond the deadline, so what ends the round is the end of the slow
/// work. The next round then begins without any pause.
#[nervix_primitives::test(start_paused = true)]
async fn a_round_whose_records_take_too_long_copies_nothing_and_begins_again() {
    let slow = Round {
        records: Duration::from_secs(25),
        ..FITTING
    };
    let copies = [phase(vec![chain(&[0])])];

    let (asked, _) = rehearse(vec![slow, FITTING], &copies).await;

    assert_eq!(asked, [records(0, 10), records(25, 35), copied(0, 26, 27),]);
}

/// Every single copy fits the deadline and their sum does not.
#[nervix_primitives::test(start_paused = true)]
async fn copies_that_take_too_long_together_do_not_fit() {
    let slow = Round {
        copy: Duration::from_secs(4),
        ..FITTING
    };
    let copies = [phase(vec![chain(&[0, 1, 2])])];

    let (asked, took) = rehearse(vec![slow, FITTING], &copies).await;

    assert_eq!(
        asked[4],
        records(13, 23),
        "the second round begins as the last copy of the first ends"
    );
    assert_eq!(took, 17);
}

/// The nodes take the units over within the deadline of the copies, so both count together. The
/// next round then begins once the last unit is recorded.
#[nervix_primitives::test(start_paused = true)]
async fn copies_and_the_units_taken_over_after_them_share_a_deadline() {
    let slow = Round {
        copy: Duration::from_secs(4),
        take_over: Duration::from_secs(3),
        ..FITTING
    };
    let copies = [phase(vec![chain(&[0])])];
    let taken_over = [merges(5, &["node-2"])];

    let (asked, took) = rehearse_handoff(vec![slow, FITTING], &copies, &taken_over).await;

    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 5),
            shared("node-2", 5, 8),
            merged("node-2", 5, 8, 11),
            recorded("node-2", 5, 11, 14),
            records(14, 24),
            copied(0, 15, 16),
            shared("node-2", 16, 17),
            merged("node-2", 5, 17, 18),
            recorded("node-2", 5, 18, 19),
        ]
    );
    assert_eq!(took, 19);
}

/// In a handoff a node prepares one unit at a time: it gets the state of the unit and records it
/// before it turns to the next. The units go beside each other once every copy is made, and a unit
/// with a replica goes to its owner first and to the replica after that.
#[nervix_primitives::test(start_paused = true)]
async fn a_node_takes_over_one_unit_at_a_time_and_a_unit_goes_to_one_node_at_a_time() {
    let copies = [phase(vec![chain(&[0])])];
    let taken_over = [
        merges(4, &["node-1", "node-2"]),
        merges(5, &["node-2"]),
        moves(6, "node-1"),
    ];

    let (mut asked, took) = rehearse_handoff(vec![FITTING], &copies, &taken_over).await;

    asked.sort_unstable();
    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 2),
            copied(6, 5, 6),
            shared("node-1", 2, 3),
            shared("node-2", 2, 3),
            shared("node-2", 5, 6),
            merged("node-1", 4, 3, 4),
            merged("node-2", 4, 6, 7),
            merged("node-2", 5, 3, 4),
            recorded("node-1", 4, 4, 5),
            recorded("node-1", 6, 6, 7),
            recorded("node-2", 4, 7, 8),
            recorded("node-2", 5, 4, 5),
        ]
    );
    assert_eq!(took, 8);
}

/// The next copy of a chain begins once the one before it ended, the chains of a phase do not wait
/// for each other, and a phase begins once the one before it ended for all of them.
#[nervix_primitives::test(start_paused = true)]
async fn the_copies_follow_the_order_of_the_handoff() {
    let copies = [
        phase(vec![chain(&[0, 1]), chain(&[2])]),
        phase(Vec::new()),
        phase(vec![chain(&[3])]),
    ];

    let (mut asked, _) = rehearse(vec![FITTING], &copies).await;

    asked.sort_unstable();
    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 2),
            copied(1, 2, 3),
            copied(2, 1, 2),
            copied(3, 3, 4),
        ]
    );
}

/// The next units of a regrouped ingestor divide the state of its running ones. They go through it
/// side by side, and none waits for another before it turns to the next running unit. Between them
/// they write the state of each running unit once, and each writes that of another one.
#[nervix_primitives::test(start_paused = true)]
async fn the_readers_of_a_chain_share_the_state_and_keep_their_own_pace() {
    let round = Round {
        copy: Duration::from_secs(3),
        ..FITTING
    };
    let readers = read_by(3, vec![copy_on("node-1", 0), copy_on("node-1", 1)]);

    let (mut asked, took) = rehearse(vec![round], &[phase(vec![readers])]).await;

    asked.sort_unstable();
    assert_eq!(
        asked,
        [
            records(0, 10),
            emptied(0, 1, 2),
            emptied(0, 1, 2),
            copied(0, 1, 4),
            emptied(1, 2, 3),
            emptied(1, 4, 5),
            copied(1, 2, 5),
        ]
    );
    assert_eq!(took, 5);
}

/// A handoff asks another node for each capture with a request of its own and has only so many of
/// them under way. A reader that waits for room there holds up none that is ahead of it, and what
/// the leading node owns needs no request.
#[nervix_primitives::test(start_paused = true)]
async fn another_node_has_room_for_only_so_many_captures() {
    let readers = read_by(5, vec![copy_on("node-2", 0), copy_on("node-1", 1)]);

    let (mut asked, took) = rehearse(vec![FITTING], &[phase(vec![readers])]).await;

    asked.sort_unstable();
    assert_eq!(
        asked,
        [
            records(0, 10),
            emptied(0, 1, 2),
            emptied(0, 2, 3),
            emptied(0, 2, 3),
            emptied(0, 3, 4),
            copied(0, 1, 2),
            emptied(1, 2, 3),
            emptied(1, 3, 4),
            emptied(1, 3, 4),
            emptied(1, 4, 5),
            copied(1, 2, 3),
        ]
    );
    assert_eq!(took, 5);
}

/// An operator can raise the deadline while a rehearsal runs, and the next round counts it.
#[nervix_primitives::test(start_paused = true)]
async fn each_round_measures_against_the_deadline_it_began_with() {
    let short = Round {
        records: Duration::from_secs(15),
        ..FITTING
    };
    let raised = Round {
        deadline: Duration::from_secs(20),
        ..short
    };

    let (asked, _) = rehearse(vec![short, raised], &[]).await;

    assert_eq!(asked, [records(0, 10), records(15, 35),]);
}

/// A leader that cannot commit would fail the publication at its very end. A round begins once it
/// can commit, and counts only if it still can when the copies are made.
#[nervix_primitives::test(start_paused = true)]
async fn a_round_counts_only_while_the_leader_can_commit() {
    let unconfirmed = Round {
        ready_after: Duration::from_secs(60),
        commits_after: false,
        ..FITTING
    };

    let (asked, _) = rehearse(vec![unconfirmed, FITTING], &[]).await;

    assert_eq!(asked, [records(60, 70), records(61, 71),]);
}
