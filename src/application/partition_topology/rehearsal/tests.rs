//! Tests of the rounds of a rehearsal, through a cluster that takes as long as each test says.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of when a round fits, of what a round that does not fit leaves out, of the
//!   order and the overlap of its copies and of the units the nodes take over, and of how the
//!   leader's readiness to commit bounds it.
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

/// How one round of a scripted cluster goes.
#[derive(Clone, Copy)]
struct Round {
    /// How long it takes until the leader can commit.
    ready_after: Duration,
    deadline: Duration,
    records: Duration,
    /// How long each single copy takes.
    copy: Duration,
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
        from: u64,
        to: u64,
    },
    /// Every holder read this many shares of what it saved, one for each unit that takes it over.
    Shares {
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

/// The copy of the state of `partition`, made from `from` to `to`.
fn copied(partition: u32, from: u64, to: u64) -> Asked {
    Asked::Copy {
        unit: Unit::partition(partition),
        from,
        to,
    }
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).expect("the test name is valid")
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

    async fn copy_state(&self, copy: &UnitCopy) {
        let from = self.seconds(Instant::now());
        sleep(self.round().copy).await;
        self.record(Asked::Copy {
            unit: copy.unit.unit,
            from,
            to: self.seconds(Instant::now()),
        });
    }

    async fn read_shares(&self, divided: &DividedState) {
        let (from, to) = self.take_over_step().await;
        self.record(Asked::Shares {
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

fn copy_of(partition: u32) -> UnitCopy {
    UnitCopy {
        unit: unit_of(partition),
        owner: node("node-1"),
        readers: std::num::NonZeroU32::MIN,
    }
}

/// The unit `partition`, which another node hands over as it is.
fn moves(partition: u32) -> TakenOverUnit {
    TakenOverUnit {
        unit: unit_of(partition),
        state: TakenOverState::Moved(copy_of(partition)),
    }
}

/// The unit `partition`, whose state is merged from one share of every running unit.
fn merges(partition: u32) -> TakenOverUnit {
    TakenOverUnit {
        unit: unit_of(partition),
        state: TakenOverState::Merged(Arc::new(DividedState {
            holders: BTreeMap::from([(node("node-1"), vec![unit_of(0)])]),
            shares: std::num::NonZeroU32::new(3).expect("three is not zero"),
        })),
    }
}

/// The units each node takes over.
fn taken_over<const NODES: usize>(
    nodes: [(&str, Vec<TakenOverUnit>); NODES],
) -> BTreeMap<ClusterNodeName, Vec<TakenOverUnit>> {
    BTreeMap::from(nodes.map(|(name, units)| (node(name), units)))
}

fn chain(steps: &[&[u32]]) -> CopyChain {
    let mut chain = CopyChain { steps: Vec::new() };
    for step in steps {
        chain
            .steps
            .push(step.iter().map(|unit| copy_of(*unit)).collect());
    }
    chain
}

fn phase(chains: Vec<CopyChain>) -> CopyPhase {
    CopyPhase { chains }
}

/// Rehearses `copies` through `rounds` until a round fits, for a handoff that no node takes a unit
/// over in. Returns what the cluster was asked for, ordered by round, and how many seconds the
/// rehearsal took.
async fn rehearse(rounds: Vec<Round>, copies: &[CopyPhase]) -> (Vec<Asked>, u64) {
    rehearse_handoff(rounds, copies, &BTreeMap::new()).await
}

/// The same for a handoff in which the nodes take `taken_over` over.
async fn rehearse_handoff(
    rounds: Vec<Round>,
    copies: &[CopyPhase],
    taken_over: &BTreeMap<ClusterNodeName, Vec<TakenOverUnit>>,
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
    let copies = [phase(vec![chain(&[&[0]])]), phase(vec![chain(&[&[0]])])];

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
    let copies = [phase(vec![chain(&[&[0]])])];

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
    let copies = [phase(vec![chain(&[&[0], &[1], &[2]])])];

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
    let copies = [phase(vec![chain(&[&[0]])])];
    let taken_over = taken_over([("node-2", vec![merges(5)])]);

    let (asked, took) = rehearse_handoff(vec![slow, FITTING], &copies, &taken_over).await;

    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 5),
            Asked::Shares {
                of: 3,
                from: 5,
                to: 8,
            },
            merged("node-2", 5, 8, 11),
            recorded("node-2", 5, 11, 14),
            records(14, 24),
            copied(0, 15, 16),
            Asked::Shares {
                of: 3,
                from: 16,
                to: 17,
            },
            merged("node-2", 5, 17, 18),
            recorded("node-2", 5, 18, 19),
        ]
    );
    assert_eq!(took, 19);
}

/// In a handoff a node prepares one unit at a time: it gets the state of the unit and records it
/// before it turns to the next. The nodes do that beside each other, once every copy is made.
#[nervix_primitives::test(start_paused = true)]
async fn each_node_takes_its_units_over_one_after_another() {
    let copies = [phase(vec![chain(&[&[0]])])];
    let taken_over = taken_over([
        ("node-1", vec![merges(4), moves(6)]),
        ("node-2", vec![merges(5)]),
    ]);

    let (mut asked, took) = rehearse_handoff(vec![FITTING], &copies, &taken_over).await;

    asked.sort_unstable();
    let shares = Asked::Shares {
        of: 3,
        from: 2,
        to: 3,
    };
    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 2),
            copied(6, 5, 6),
            shares.clone(),
            shares,
            merged("node-1", 4, 3, 4),
            merged("node-2", 5, 3, 4),
            recorded("node-1", 4, 4, 5),
            recorded("node-1", 6, 6, 7),
            recorded("node-2", 5, 4, 5),
        ]
    );
    assert_eq!(took, 7);
}

/// The next copies of a chain begin once those before them ended, the chains of a phase do not wait
/// for each other, and a phase begins once the one before it ended for all of them.
#[nervix_primitives::test(start_paused = true)]
async fn the_copies_follow_the_order_of_the_handoff() {
    let copies = [
        phase(vec![chain(&[&[0], &[1, 2]]), chain(&[&[3]])]),
        phase(Vec::new()),
        phase(vec![chain(&[&[4]])]),
    ];

    let (mut asked, _) = rehearse(vec![FITTING], &copies).await;

    asked.sort_unstable();
    assert_eq!(
        asked,
        [
            records(0, 10),
            copied(0, 1, 2),
            copied(1, 2, 3),
            copied(2, 2, 3),
            copied(3, 1, 2),
            copied(4, 3, 4),
        ]
    );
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
