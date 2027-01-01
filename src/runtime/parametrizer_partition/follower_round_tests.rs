//! What the rounds of a partition's owner leave its followers with.
//!
//! Layer: test harness.
//! - **Owns.** The claims that a follower its owner counts as current holds exactly the owner's
//!   table, whatever was lost, cut short, out of reach or restarted before, that a follower holds
//!   it too once the owner confirmed its table, and that a follower whose node runs no graph holds
//!   nobody back.
//! - **Depends on.** The production owner, its rounds and the production views of every node, over
//!   a model of the way between them.
//! - **Must not know.** How news travels, or what an entry point does while it waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nonzero_ext::nonzero;

use super::{
    super::{
        expiry::tests::{drain_idle, remove_drained},
        tests::{at, clock_at, ordered, subject, tenant},
    },
    *,
};

/// The tenants whose branches these tests place. The partition keeps two branches, so there is
/// always a tenant without one.
pub(super) const TENANTS: [&str; 4] = ["acme", "beta", "delta", "gamma"];

/// The nodes that follow the partition. The first two are in its schedule. The last one runs an
/// entry point, and follows once it asked the owner for a branch.
const FOLLOWING: [&str; 3] = ["node-2", "node-3", ENTRY_POINT];
const ENTRY_POINT: &str = "node-4";

pub(in crate::runtime::parametrizer_partition) fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the fixture node is valid")
}

/// The node that owns the partition.
pub(in crate::runtime::parametrizer_partition) fn owning() -> ClusterNodeName {
    node("node-1")
}

/// The followers the partition's schedule names.
fn scheduled() -> [ClusterNodeName; 2] {
    let [first, second, _] = FOLLOWING;
    [node(first), node(second)]
}

/// One table of the partition, in a form that compares and prints.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Table {
    version: u64,
    branches: BTreeMap<&'static str, BranchTableEntry>,
}

impl Table {
    pub(super) fn of_owner(owner: &ParametrizerPartition) -> Self {
        let branches = owner.table.branches.iter();
        Self::of(
            owner.table.version,
            branches.map(|(key, entry)| (key, entry.clone())),
        )
    }

    /// The owner's table `service` holds, if it holds one.
    pub(super) fn held_by(service: &ParametrizerPartitionService) -> Option<Self> {
        Self::shown_by(&service.view.load_full())
    }

    /// The owner's table `view` shows, if one has reached its node.
    pub(super) fn shown_by(view: &BranchTableView) -> Option<Self> {
        view.owner.as_ref()?;
        Some(Self::of(
            view.version,
            view.decided().map(|(key, entry)| (key, entry.clone())),
        ))
    }

    fn of<'a>(
        version: u64,
        entries: impl IntoIterator<Item = (&'a BranchKey, BranchTableEntry)>,
    ) -> Self {
        let mut branches = BTreeMap::new();
        for (key, mut entry) in entries {
            let name = TENANTS
                .into_iter()
                .find(|name| tenant(name) == *key)
                .assured("a table holds only branches these tests place");
            // How a branch came into a follower's table is a note of that follower.
            entry.witnessed = false;
            branches.insert(name, entry);
        }
        Self { version, branches }
    }
}

/// What becomes of one message of the owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bolero::TypeGenerator)]
enum Fate {
    /// The follower takes it, and the owner hears the answer.
    Answered,
    /// The follower never gets it.
    Lost,
    /// The follower takes it, and its answer gets lost.
    AnswerLost,
    /// The round ends before the follower gets it.
    CutShort,
    /// The follower takes it, and the round ends before the owner hears the answer.
    CutShortAfterwards,
}

/// What goes wrong with the messages of one occasion.
#[derive(Clone, Debug, Default, bolero::TypeGenerator)]
struct Troubles {
    /// What becomes of the first messages. Every later one is answered.
    #[generator(bolero::generator::produce_with::<Vec<Fate>>().len(0_usize..=6))]
    fates: Vec<Fate>,
    /// The registry cannot be stored.
    store_fails: bool,
}

/// What happens around the owner before it runs a round.
#[derive(Clone, Copy, Debug, bolero::TypeGenerator)]
enum Event {
    /// A follower's node goes out of the owner's reach, or comes back.
    ReachChanges {
        #[generator(0..FOLLOWING.len())]
        follower: usize,
    },
    /// A follower's node starts anew, and has no table any more. It runs graphs, or none because
    /// it could not build them.
    FollowerRestarts {
        #[generator(0..FOLLOWING.len())]
        follower: usize,
        runs_graphs: bool,
    },
    /// A follower's node reads the owner's table by itself, as it does for a branch it lacks.
    FollowerReads {
        #[generator(0..FOLLOWING.len())]
        follower: usize,
    },
    /// A newly applied schedule keeps the owner.
    Rescheduled,
    /// The entry point asks the owner for the first time.
    EntryPointEnrolls,
    /// The owner's node restarts, and goes on from the registry it stored last.
    OwnerRestarts,
}

/// Why the owner tells its followers something.
#[derive(Clone, Copy, Debug, bolero::TypeGenerator)]
enum Occasion {
    /// An entry point asks for the branch of a tenant.
    Place {
        #[generator(0..TENANTS.len())]
        tenant: usize,
    },
    /// Idle branches end.
    Expire,
    /// A record comes for a branch the table names already.
    Report,
    /// The owner looks at its partition by itself.
    Look,
    /// A follower's node restored branches, and asks whether the table it holds is still the
    /// owner's.
    Ask {
        #[generator(0..FOLLOWING.len())]
        follower: usize,
    },
}

#[derive(Clone, Debug, bolero::TypeGenerator)]
struct Step {
    event: Option<Event>,
    occasion: Occasion,
    /// Nothing goes wrong with the owner's messages without them.
    troubles: Option<Troubles>,
}

/// The registry the owner's node stored last.
#[derive(Clone, Default)]
pub(in crate::runtime::parametrizer_partition) struct Stored {
    entries: Vec<BranchSnapshotEntry<BranchKey>>,
    version: u64,
}

struct Follower {
    service: Arc<ParametrizerPartitionService>,
    within_reach: bool,
    /// A node that runs no graph holds no part of the partition, so it has no table.
    runs_graphs: bool,
}

impl Follower {
    /// The node starts anew, without a table.
    fn restart(&mut self, runs_graphs: bool) {
        self.service = service(None);
        self.runs_graphs = runs_graphs;
    }
}

/// The nodes around a partition's owner.
struct Nodes {
    /// The service on the owner's own node. Followers read the complete table from its view.
    home: Arc<ParametrizerPartitionService>,
    followers: BTreeMap<ClusterNodeName, Follower>,
    stored: blocking::Mutex<Stored>,
}

/// One message as it left the owner.
struct Sent {
    follower: ClusterNodeName,
    /// Whether it announced the complete table instead of one change.
    complete: bool,
    fate: Fate,
}

/// The way from the owner to its followers in one round.
struct Way<'a> {
    nodes: &'a Nodes,
    must_persist: u64,
    store_fails: bool,
    fates: blocking::Mutex<std::vec::IntoIter<Fate>>,
    sent: blocking::Mutex<Vec<Sent>>,
}

impl<'a> Way<'a> {
    fn new(nodes: &'a Nodes, must_persist: u64, troubles: Troubles) -> Self {
        Self {
            nodes,
            must_persist,
            store_fails: troubles.store_fails,
            fates: blocking::Mutex::new(troubles.fates.into_iter()),
            sent: blocking::Mutex::default(),
        }
    }
}

impl FollowerNews for Way<'_> {
    fn reaches(&self, follower: &ClusterNodeName) -> bool {
        self.nodes.followers[follower].within_reach
    }

    fn store(&self, owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
        if self.store_fails {
            return Err(RemoteOperationFailure::failed(
                subject_failure(&owner.subject),
                "the model's store has no room",
            ));
        }
        let version = owner.registry.version();
        *self.nodes.stored.lock() = Stored {
            entries: owner.registry.snapshot_entries(),
            version,
        };
        owner.last_persisted_lsm = version;
        Ok(())
    }

    async fn tell(
        &self,
        follower: &ClusterNodeName,
        news: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, FollowerTellRefusal> {
        let complete = match &news {
            BranchPublicationRequest::Publish(_) => false,
            BranchPublicationRequest::ReplaceTable { .. } => {
                assert!(
                    self.nodes.stored.lock().version >= self.must_persist,
                    "every removal, drain, release, transition step or WASM record is stored \
                     before a follower gets the complete table"
                );
                true
            }
        };
        let fate = self.fates.lock().next().unwrap_or(Fate::Answered);
        self.sent.lock().push(Sent {
            follower: follower.clone(),
            complete,
            fate,
        });
        let unheard = FollowerTellRefusal::Operation(RemoteOperationFailure::failed(
            subject_failure(&subject()),
            "the model lost it",
        ));
        match fate {
            Fate::Lost => return Err(unheard),
            Fate::CutShort => std::future::pending::<()>().await,
            Fate::Answered | Fate::AnswerLost | Fate::CutShortAfterwards => {}
        }
        let follower = &self.nodes.followers[follower];
        let held = if follower.runs_graphs {
            follower
                .service
                .take_news(&owning(), &news, FormerViews::default, |version| {
                    std::future::ready(complete_table(&self.nodes.home, version))
                })
                .await
                .map_err(FollowerTellRefusal::Operation)
        } else {
            Err(FollowerTellRefusal::RunsNoGraph)
        };
        match fate {
            Fate::AnswerLost => return Err(unheard),
            Fate::CutShortAfterwards => std::future::pending::<()>().await,
            Fate::Answered | Fate::Lost | Fate::CutShort => {}
        }
        held
    }
}

/// The table of the owner's node as a follower builds it from the pages that node serves.
pub(super) fn served_table(home: &ParametrizerPartitionService) -> OwnersTable {
    let view = home.view.load_full();
    let entries = view.wire_entries(0, view.branches.len());
    OwnersTable {
        owner: owning(),
        start: view
            .start
            .assured("the node that owns the partition shows the owner's table"),
        table: BranchTable::from_wire(tenant_order(), view.version, entries)
            .assured("a branch these tests place has a valid key"),
    }
}

/// The same table for a follower that was told to read it at `version`.
pub(in crate::runtime::parametrizer_partition) fn complete_table(
    home: &ParametrizerPartitionService,
    version: u64,
) -> error_stack::Result<OwnersTable, BranchOwnershipError> {
    let served = served_table(home);
    if served.table.version != version {
        return Err(Report::new(BranchOwnershipError::Unavailable));
    }
    Ok(served)
}

/// The service of a node that installed the partition: the owner's when it holds one, and otherwise
/// a follower's without a table.
pub(in crate::runtime::parametrizer_partition) fn service(
    owner: Option<ParametrizerPartition>,
) -> Arc<ParametrizerPartitionService> {
    ParametrizerPartitionService::new(
        subject(),
        owner,
        owning(),
        tenant_order(),
        1,
        clock_at(at(0)),
        ServiceOrigin::default(),
    )
}

/// The owner that goes on from `stored` with `followers`, and the service on its node. The
/// partition keeps two branches, and ends each of them three milliseconds after its last record.
pub(in crate::runtime::parametrizer_partition) fn owner_from(
    stored: Stored,
    followers: Vec<ClusterNodeName>,
) -> (ParametrizerPartition, Arc<ParametrizerPartitionService>) {
    let mut owner = ParametrizerPartition::new(
        subject(),
        Some(nonzero!(2usize)),
        std::time::Duration::from_millis(3),
        followers,
        tenant_order(),
        nervix_models::CheckpointLineage::new(1).into(),
    );
    for BranchSnapshotEntry {
        key,
        last_ingestion,
        incarnation,
        wasm,
        claimed_in,
    } in stored.entries
    {
        owner.restore_entry(ordered(&key), last_ingestion, incarnation, wasm, claimed_in);
    }
    owner.registry.set_version(stored.version);
    owner.table.version = stored.version;
    owner.last_persisted_lsm = stored.version;
    let home = service(Some(owner));
    let owner = home
        .owner
        .try_lock()
        .assured("nobody else knows this service yet")
        .take()
        .verified("the service was made with its owner");
    (owner, home)
}

/// A partition with its owner and the nodes that follow it.
struct Partition {
    owner: ParametrizerPartition,
    nodes: Nodes,
    /// The time of the present step, in milliseconds.
    now: i64,
    /// Every table the owner had so far, before and after a restart.
    tables: Vec<Table>,
}

impl Partition {
    fn start() -> Self {
        let mut followers = BTreeMap::new();
        for name in FOLLOWING {
            followers.insert(
                node(name),
                Follower {
                    service: service(None),
                    within_reach: true,
                    runs_graphs: true,
                },
            );
        }
        let (owner, home) = owner_from(Stored::default(), scheduled().to_vec());
        Self {
            tables: vec![Table::of_owner(&owner)],
            owner,
            nodes: Nodes {
                home,
                followers,
                stored: blocking::Mutex::default(),
            },
            now: 0,
        }
    }

    fn follower(&mut self, name: &str) -> &mut Follower {
        self.nodes
            .followers
            .get_mut(&node(name))
            .assured("these tests name only nodes that can follow the partition")
    }

    /// What the owner knows of the table on the follower `name`.
    fn known(&self, name: &str) -> FollowerTable {
        self.owner.followers.tables[&node(name)]
    }

    fn take(&mut self, step: Step) {
        self.now += 1;
        match step.event {
            Some(Event::ReachChanges { follower }) => {
                let follower = self.follower(FOLLOWING[follower]);
                follower.within_reach = !follower.within_reach;
            }
            Some(Event::FollowerRestarts {
                follower,
                runs_graphs,
            }) => self.follower(FOLLOWING[follower]).restart(runs_graphs),
            Some(Event::FollowerReads { follower }) => {
                let table = served_table(&self.nodes.home);
                let follower = self.follower(FOLLOWING[follower]);
                if follower.runs_graphs {
                    let question = follower.service.confirmation.begin_question();
                    follower.service.take_read_table(table, question);
                }
            }
            Some(Event::Rescheduled) => self.owner.followers.reschedule(&scheduled()),
            // An entry point runs in a graph.
            Some(Event::EntryPointEnrolls) => {
                if self.follower(ENTRY_POINT).runs_graphs {
                    self.owner.followers.enroll(&node(ENTRY_POINT));
                }
            }
            Some(Event::OwnerRestarts) => {
                let stored = self.nodes.stored.lock().clone();
                (self.owner, self.nodes.home) = owner_from(stored, scheduled().to_vec());
                self.tables.push(Table::of_owner(&self.owner));
            }
            None => {}
        }
        let troubles = step.troubles.unwrap_or_default();
        match step.occasion {
            Occasion::Place { tenant } => self.place(TENANTS[tenant], troubles),
            Occasion::Expire => self.expire(troubles),
            Occasion::Report => self.report(troubles),
            Occasion::Look => self.look_after_followers(troubles),
            Occasion::Ask { follower } => self.ask(FOLLOWING[follower], troubles),
        }
        self.assert_followers_hold_tables_of_the_owner();
    }

    /// An entry point asks for the branch of tenant `name`.
    fn place(&mut self, name: &str, troubles: Troubles) {
        let placed = self.owner.place(ordered(&tenant(name)), at(self.now));
        self.publish(placed.publication, troubles);
    }

    /// The owner ends its idle branches. They have nothing in motion, so each of them drains and is
    /// removed at once.
    fn expire(&mut self, troubles: Troubles) {
        self.drain_idle_branches(troubles.clone());
        self.remove_drained_branches(troubles);
    }

    fn drain_idle_branches(&mut self, troubles: Troubles) {
        let change = drain_idle(&mut self.owner, at(self.now));
        if change.is_some() {
            self.publish(change, troubles);
        }
    }

    /// The owner removes the branches that are drained. It stores that before anyone hears of it,
    /// its own node included.
    fn remove_drained_branches(&mut self, troubles: Troubles) {
        let Some(change) = remove_drained(&mut self.owner) else {
            return;
        };
        let stored = Way::new(&self.nodes, self.owner.must_persist_lsm(), troubles.clone())
            .store(&mut self.owner);
        if stored.is_ok() {
            self.publish(Some(change), troubles);
        } else {
            self.tables.push(Table::of_owner(&self.owner));
        }
    }

    /// A record comes for a branch the table names already. The owner answers at once, unless
    /// somebody it waits for missed a decision.
    fn report(&mut self, troubles: Troubles) {
        let way = Way::new(
            &self.nodes,
            self.owner.must_persist_lsm(),
            Troubles::default(),
        );
        if !self.nodes.home.table_is_current(&self.owner, &way) {
            self.publish(None, troubles);
        }
    }

    /// The owner took no decision, and looks whether somebody missed one.
    fn look_after_followers(&mut self, troubles: Troubles) {
        let way = Way::new(
            &self.nodes,
            self.owner.must_persist_lsm(),
            Troubles::default(),
        );
        if self.nodes.home.owes_news(&self.owner, &way) {
            self.publish(None, troubles);
        }
    }

    /// The node of `name` restored branches, and asks whether the table it holds is still the
    /// owner's. A node out of reach asks nobody, and one without graphs has nothing to ask for.
    fn ask(&mut self, name: &str, troubles: Troubles) {
        let asking = node(name);
        let follower = &self.nodes.followers[&asking];
        if !follower.within_reach || !follower.runs_graphs {
            return;
        }
        let held = follower.service.held_table();
        let present = FollowerTable::Confirmed(self.owner.table.version);
        let misses_nothing =
            held.version.is_some() && self.owner.followers.tables.get(&asking) == Some(&present);
        let store_fails = troubles.store_fails;
        let way = Way::new(&self.nodes, self.owner.must_persist_lsm(), troubles);
        let answer = self
            .nodes
            .home
            .confirm_table(
                &mut self.owner,
                &asking,
                held,
                &FormerViews::default(),
                &way,
            )
            .now_or_never();
        let sent = way.sent.into_inner();

        assert!(
            sent.len() <= 1,
            "a question brings at most the complete table"
        );
        assert!(
            !misses_nothing || sent.is_empty(),
            "a follower that holds the owner's table gets nothing again"
        );
        for message in &sent {
            assert!(message.follower == asking && message.complete);
        }
        match answer {
            Some(Ok(())) => assert_eq!(
                Table::held_by(&self.nodes.followers[&asking].service),
                Some(Table::of_owner(&self.owner)),
                "{name} holds the owner's table once the owner confirmed it"
            ),
            Some(Err(_)) => assert!(
                store_fails || sent.iter().any(|message| message.fate != Fate::Answered),
                "a question without troubles is answered"
            ),
            None => assert!(
                sent.iter().any(|message| matches!(
                    message.fate,
                    Fate::CutShort | Fate::CutShortAfterwards
                )),
                "a question waits for nothing but the table on its way"
            ),
        }
    }

    /// Runs the round the owner owes after `change`, or after it looked at its followers without
    /// one, and checks whom it told what.
    fn publish(&mut self, change: Option<BranchTablePublication>, troubles: Troubles) {
        self.tables.push(Table::of_owner(&self.owner));
        // The followers that this change alone leaves without need of the complete table: it is all
        // they lack, or their node runs no graph.
        let mut need_only_the_change = BTreeSet::new();
        if let Some(change) = &change {
            for (name, known) in &self.owner.followers.tables {
                let hears_the_change = match known {
                    FollowerTable::Unconfirmed => false,
                    FollowerTable::Confirmed(version) => *version == change.follows,
                    FollowerTable::WithoutGraphs => true,
                };
                let follower = &self.nodes.followers[name];
                let held = Table::held_by(&follower.service);
                let is_enough = !follower.runs_graphs
                    || held.is_some_and(|held| held.version == change.follows);
                if hears_the_change && is_enough {
                    need_only_the_change.insert(name.clone());
                }
            }
        }
        let store_fails = troubles.store_fails;
        let way = Way::new(&self.nodes, self.owner.must_persist_lsm(), troubles);
        let round = self
            .nodes
            .home
            .publish_table(
                &mut self.owner,
                change.as_ref(),
                &FormerViews::default(),
                &way,
            )
            .now_or_never();
        let current = self.nodes.home.table_is_current(&self.owner, &way);
        let sent = way.sent.into_inner();

        let mut told = BTreeSet::new();
        for message in &sent {
            assert!(
                self.nodes.followers[&message.follower].within_reach,
                "a round passes over a follower out of reach"
            );
            assert!(
                told.insert((message.follower.clone(), message.complete)),
                "a round tells a follower everything once"
            );
            assert!(
                !message.complete || !need_only_the_change.contains(&message.follower),
                "a follower that needs only the change does not get the complete table"
            );
        }
        match round {
            None => {
                let last = sent
                    .last()
                    .verified("a round that sent nothing had nothing to wait for");
                assert!(
                    matches!(last.fate, Fate::CutShort | Fate::CutShortAfterwards),
                    "a round waits for nothing but its own messages"
                );
            }
            Some(Ok(())) => assert!(
                current,
                "a round that succeeded leaves every follower within reach current"
            ),
            Some(Err(_)) if store_fails => {}
            Some(Err(_)) => {
                let mut unanswered = BTreeSet::new();
                for message in sent {
                    if message.fate != Fate::Answered {
                        unanswered.insert(message.follower);
                    }
                }
                assert!(!unanswered.is_empty(), "a round without troubles succeeds");
                for (name, known) in &self.owner.followers.tables {
                    let answered = match known {
                        FollowerTable::Unconfirmed => false,
                        FollowerTable::Confirmed(version) => *version == self.owner.table.version,
                        FollowerTable::WithoutGraphs => true,
                    };
                    assert!(
                        unanswered.contains(name)
                            || answered
                            || !self.nodes.followers[name].within_reach,
                        "one follower that does not answer keeps no news from the others"
                    );
                }
            }
        }
    }

    /// Every table a follower holds is one its owner had. A follower the owner counts as current
    /// holds the table the owner has now, unless its node restarted in the meantime.
    fn assert_followers_hold_tables_of_the_owner(&self) {
        for (name, follower) in &self.nodes.followers {
            let Some(held) = Table::held_by(&follower.service) else {
                continue;
            };
            assert!(
                self.tables.contains(&held),
                "{} holds {held:?}, which its owner never had",
                name.as_str()
            );
            let current = FollowerTable::Confirmed(self.owner.table.version);
            if self.owner.followers.tables.get(name) == Some(&current) {
                assert_eq!(
                    held,
                    Table::of_owner(&self.owner),
                    "{} holds the table its owner counts it to hold",
                    name.as_str()
                );
            }
        }
    }

    /// Everything works again. The owner's own look repairs every follower that missed something,
    /// and its next change also those whose nodes restarted. A follower that ran no graph gets the
    /// table once it runs some, though nothing changes after that.
    fn settle(&mut self) {
        for follower in self.nodes.followers.values_mut() {
            follower.within_reach = true;
        }
        self.look_after_followers(Troubles::default());
        for name in self.owner.followers.tables.keys() {
            if let Some(held) = Table::held_by(&self.nodes.followers[name].service) {
                assert_eq!(
                    held,
                    Table::of_owner(&self.owner),
                    "{} holds the owner's table once the owner looked after it",
                    name.as_str()
                );
            }
        }

        let absent = TENANTS
            .into_iter()
            .find(|name| !self.owner.registry.contains_key(&tenant(name)))
            .verified("the partition keeps fewer branches than there are tenants");
        self.now += 1;
        self.place(absent, Troubles::default());
        for name in self.owner.followers.tables.keys() {
            let follower = &self.nodes.followers[name];
            if follower.runs_graphs {
                assert_eq!(
                    Table::held_by(&follower.service),
                    Some(Table::of_owner(&self.owner)),
                    "{} holds the owner's table once nothing goes wrong any more",
                    name.as_str()
                );
            }
        }

        for follower in self.nodes.followers.values_mut() {
            if !follower.runs_graphs {
                follower.restart(true);
            }
        }
        self.look_after_followers(Troubles::default());
        for name in self.owner.followers.tables.keys() {
            assert_eq!(
                Table::held_by(&self.nodes.followers[name].service),
                Some(Table::of_owner(&self.owner)),
                "{} holds the owner's table once every node runs graphs",
                name.as_str()
            );
        }
    }
}

/// However decisions, questions, lost news, lost answers, rounds that were cut short, failed stores,
/// nodes out of reach, restarts and nodes that run no graph follow each other, a follower the owner
/// counts as current holds exactly the owner's table, and so does one whose question the owner
/// answered. Once nothing goes wrong any more, the next change leaves all of them with it.
#[test]
fn bolero_rounds_leave_every_current_follower_with_the_owners_table() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_generator(bolero::generator::produce_with::<Vec<Step>>().len(0_usize..=24))
        .cloned()
        .for_each(|steps| {
            let mut partition = Partition::start();
            for step in steps {
                partition.take(step);
            }
            partition.settle();
        });
}

/// A follower whose answer is missing stays behind, and the others hear the news all the same.
#[test]
fn one_follower_that_does_not_answer_keeps_no_news_from_the_others() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    partition.place(
        "beta",
        Troubles {
            fates: vec![Fate::Lost],
            store_fails: false,
        },
    );

    let version = partition.owner.table.version;
    assert_eq!(partition.known("node-2"), FollowerTable::Unconfirmed);
    assert_eq!(partition.known("node-3"), FollowerTable::Confirmed(version));
    partition.settle();
}

/// A follower whose node runs no graph runs no part of a branch, so no record waits for it. The
/// owner still tells it of every change, in case it runs graphs by then.
#[test]
fn a_follower_that_runs_no_graph_holds_nobody_back() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    partition.follower("node-3").restart(false);
    partition.owner.followers.reschedule(&scheduled());

    for name in ["beta", "gamma"] {
        partition.place(name, Troubles::default());
        let version = partition.owner.table.version;
        assert_eq!(partition.known("node-2"), FollowerTable::Confirmed(version));
        assert_eq!(partition.known("node-3"), FollowerTable::WithoutGraphs);
        let way = Way::new(
            &partition.nodes,
            partition.owner.must_persist_lsm(),
            Troubles::default(),
        );
        assert!(
            partition
                .nodes
                .home
                .table_is_current(&partition.owner, &way),
            "a record of a branch the table names is answered at once"
        );
    }
    partition.settle();
}

/// A node that ran no graph when it was told of a change may run graphs since. It gets the owner's
/// table with the next change, even when it has read the table before that change by itself.
#[test]
fn a_follower_that_runs_its_first_graphs_gets_the_table_with_the_next_change() {
    for reads_by_itself in [false, true] {
        let mut partition = Partition::start();
        partition.follower("node-3").restart(false);
        partition.place("acme", Troubles::default());
        assert_eq!(partition.known("node-3"), FollowerTable::WithoutGraphs);

        partition.follower("node-3").restart(true);
        if reads_by_itself {
            let table = served_table(&partition.nodes.home);
            let service = partition.follower("node-3").service.clone();
            service.take_read_table(table, service.confirmation.begin_question());
        }
        partition.place("beta", Troubles::default());
        assert_eq!(
            Table::held_by(&partition.follower("node-3").service),
            Some(Table::of_owner(&partition.owner))
        );
        let version = partition.owner.table.version;
        assert_eq!(partition.known("node-3"), FollowerTable::Confirmed(version));
    }
}

/// A follower that answers the complete table with another revision did not take it. Its owner does
/// not count it as current, and brings it the table again with the next round.
#[test]
fn a_follower_that_answers_with_another_table_stays_behind() {
    /// A way on which every follower answers that it holds no table.
    struct HoldsNone<'a>(Way<'a>);

    impl FollowerNews for HoldsNone<'_> {
        fn reaches(&self, follower: &ClusterNodeName) -> bool {
            self.0.reaches(follower)
        }

        fn store(&self, owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
            self.0.store(owner)
        }

        async fn tell(
            &self,
            _: &ClusterNodeName,
            _: BranchPublicationRequest,
        ) -> Result<HeldBranchTable, FollowerTellRefusal> {
            Ok(HeldBranchTable { version: None })
        }
    }

    let mut partition = Partition::start();
    let change = partition
        .owner
        .place(ordered(&tenant("acme")), at(1))
        .publication;
    let way = HoldsNone(Way::new(
        &partition.nodes,
        partition.owner.must_persist_lsm(),
        Troubles::default(),
    ));
    let round = partition
        .nodes
        .home
        .publish_table(
            &mut partition.owner,
            change.as_ref(),
            &FormerViews::default(),
            &way,
        )
        .now_or_never();

    assert!(matches!(
        round,
        Some(Err(RemoteOperationFailure::Failed { .. }))
    ));
    for follower in scheduled() {
        assert_eq!(
            partition.known(follower.as_str()),
            FollowerTable::Unconfirmed
        );
    }
    partition.settle();
}

/// The next change alone would leave out what a follower lost when its node restarted, so the
/// follower gets the complete table in the same round.
#[test]
fn a_follower_that_lost_its_table_gets_all_of_it_with_the_next_change() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    partition.follower("node-2").restart(true);

    partition.place("beta", Troubles::default());
    assert_eq!(
        Table::held_by(&partition.follower("node-2").service),
        Some(Table::of_owner(&partition.owner))
    );
}

/// A follower may install the partition anew with a new schedule, and has no table then. The owner
/// that keeps the partition brings every follower the complete table again.
#[test]
fn a_new_schedule_brings_every_follower_the_complete_table_again() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    partition.follower("node-2").restart(true);

    partition.owner.followers.reschedule(&scheduled());
    partition.look_after_followers(Troubles::default());
    assert_eq!(
        Table::held_by(&partition.follower("node-2").service),
        Some(Table::of_owner(&partition.owner))
    );
}

/// An entry point follows the partition once it enrolled, and gets the complete table first.
#[test]
fn an_entry_point_that_enrolls_gets_the_complete_table() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    assert_eq!(
        Table::held_by(&partition.follower(ENTRY_POINT).service),
        None
    );

    assert!(partition.owner.followers.enroll(&node(ENTRY_POINT)));
    assert!(!partition.owner.followers.enroll(&node(ENTRY_POINT)));
    partition.look_after_followers(Troubles::default());
    assert_eq!(
        Table::held_by(&partition.follower(ENTRY_POINT).service),
        Some(Table::of_owner(&partition.owner))
    );
}

/// An entry point that asks for a branch runs in a graph, whatever its node answered before. So it
/// follows the partition again, and gets the complete table before the owner answers it.
#[test]
fn an_entry_point_whose_node_ran_no_graph_enrolls_again() {
    let mut partition = Partition::start();
    partition.owner.followers.enroll(&node(ENTRY_POINT));
    partition.follower(ENTRY_POINT).restart(false);
    partition.place("acme", Troubles::default());
    assert_eq!(partition.known(ENTRY_POINT), FollowerTable::WithoutGraphs);

    partition.follower(ENTRY_POINT).restart(true);
    assert!(partition.owner.followers.enroll(&node(ENTRY_POINT)));
    partition.report(Troubles::default());
    assert_eq!(
        Table::held_by(&partition.follower(ENTRY_POINT).service),
        Some(Table::of_owner(&partition.owner))
    );
}

/// Only the node the schedule names as the partition's owner can change what a follower shows.
#[test]
fn a_follower_refuses_news_of_a_node_that_does_not_own_the_partition() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    let follower = partition.follower("node-2").service.clone();
    let held = Table::held_by(&follower);

    let change = partition
        .owner
        .place(ordered(&tenant("beta")), at(1))
        .publication
        .verified("a new branch changes the table");
    let answer = follower
        .take_news(
            &node("node-3"),
            &BranchPublicationRequest::Publish(change),
            FormerViews::default,
            |version| std::future::ready(complete_table(&partition.nodes.home, version)),
        )
        .now_or_never();
    assert!(matches!(
        answer,
        Some(Err(RemoteOperationFailure::Rejected { .. }))
    ));
    assert_eq!(Table::held_by(&follower), held);
}

/// A round that was cut short no longer waits for the table it announced, while the follower may
/// still be reading it. What the owner told the follower afterwards stays.
#[nervix_primitives::test]
async fn a_table_that_arrives_late_does_not_replace_later_news() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    let follower = partition.follower("node-2").service.clone();
    let announced = partition.owner.table.version;
    let read = complete_table(&partition.nodes.home, announced)
        .assured("the owner's node serves the table it published last");
    let (arrive, arrival) = nervix_primitives::sync::oneshot::channel();
    let arrival = blocking::Mutex::new(Some(arrival));
    let home = partition.nodes.home.clone();
    let owner = owning();
    let news = BranchPublicationRequest::ReplaceTable {
        subject: subject(),
        version: announced,
    };
    let mut late =
        std::pin::pin!(
            follower.take_news(&owner, &news, FormerViews::default, |version| {
                let first = arrival.lock().take();
                let home = home.clone();
                async move {
                    match first {
                        Some(arrival) => Ok(arrival
                            .await
                            .assured("this test keeps the sender until it sends")),
                        None => complete_table(&home, version),
                    }
                }
            },)
        );
    assert!(
        late.as_mut().now_or_never().is_none(),
        "the follower is still reading the table"
    );

    partition.place("beta", Troubles::default());
    assert!(
        arrive.send(read).is_ok(),
        "the follower waits for the table"
    );
    late.await
        .expect_err("the owner no longer serves the table it had announced");
    assert_eq!(
        Table::held_by(&follower),
        Some(Table::of_owner(&partition.owner))
    );
}

/// Nobody hears of a removal the owner's node cannot store, that node's own view included. The view
/// catches up with the next change, and counts only the branches it did not show before as created.
#[test]
fn a_view_that_missed_a_decision_shows_and_counts_all_of_it_later() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    let created = *partition.nodes.home.created.borrow();

    partition.now += 10;
    partition.drain_idle_branches(Troubles::default());
    let before = Table::of_owner(&partition.owner);
    partition.remove_drained_branches(Troubles {
        fates: Vec::new(),
        store_fails: true,
    });
    assert_ne!(Table::of_owner(&partition.owner), before);
    assert_eq!(Table::held_by(&partition.nodes.home), Some(before));

    partition.place("beta", Troubles::default());
    assert_eq!(
        Table::held_by(&partition.nodes.home),
        Some(Table::of_owner(&partition.owner))
    );
    assert_eq!(*partition.nodes.home.created.borrow(), created + 1);
    partition.assert_followers_hold_tables_of_the_owner();
}

/// A follower that leaves the cluster while the owner's round is telling it a change or a complete
/// table is passed over cleanly and stays unconfirmed, so a later round brings it the complete
/// table once it returns.
#[test]
fn a_follower_that_leaves_during_a_round_is_passed_over_and_stays_behind() {
    struct DepartingFollower<'a> {
        inner: Way<'a>,
        departing: ClusterNodeName,
    }

    impl FollowerNews for DepartingFollower<'_> {
        fn reaches(&self, follower: &ClusterNodeName) -> bool {
            self.inner.reaches(follower)
        }

        fn store(&self, owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
            self.inner.store(owner)
        }

        async fn tell(
            &self,
            follower: &ClusterNodeName,
            news: BranchPublicationRequest,
        ) -> Result<HeldBranchTable, FollowerTellRefusal> {
            if follower == &self.departing {
                return Err(FollowerTellRefusal::LeftCluster);
            }
            self.inner.tell(follower, news).await
        }
    }

    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    let change = partition
        .owner
        .place(ordered(&tenant("beta")), at(2))
        .publication;
    let way = DepartingFollower {
        inner: Way::new(
            &partition.nodes,
            partition.owner.must_persist_lsm(),
            Troubles::default(),
        ),
        departing: node("node-2"),
    };
    let round = partition
        .nodes
        .home
        .publish_table(
            &mut partition.owner,
            change.as_ref(),
            &FormerViews::default(),
            &way,
        )
        .now_or_never();
    assert_eq!(round, Some(Ok(())));
    assert_eq!(partition.known("node-2"), FollowerTable::Unconfirmed);
    assert_eq!(
        partition.known("node-3"),
        FollowerTable::Confirmed(partition.owner.table.version)
    );

    // Also when sending the complete table (no incremental change).
    let round = partition
        .nodes
        .home
        .publish_table(&mut partition.owner, None, &FormerViews::default(), &way)
        .now_or_never();
    assert_eq!(round, Some(Ok(())));
    assert_eq!(partition.known("node-2"), FollowerTable::Unconfirmed);

    // Once node-2 is reachable again, settling brings it the complete table.
    partition.settle();
    partition.assert_followers_hold_tables_of_the_owner();
}

/// Pure creations outside a transition wait for the partition's lifecycle offers, snapshot
/// interval or a sync rather than storing on a follower's first complete table, whereas an
/// unstored removal still blocks both the owner's view and every follower until stored.
#[test]
fn a_pure_creation_sends_the_complete_table_without_storing_while_a_removal_stores_first() {
    let mut partition = Partition::start();
    partition.place("acme", Troubles::default());
    assert_eq!(partition.nodes.stored.lock().version, 0);
    assert_eq!(
        Table::held_by(&partition.follower("node-2").service),
        Some(Table::of_owner(&partition.owner))
    );

    partition.now += 10;
    partition.drain_idle_branches(Troubles::default());
    let before_removal = Table::of_owner(&partition.owner);
    partition.remove_drained_branches(Troubles {
        fates: Vec::new(),
        store_fails: true,
    });
    assert_eq!(
        Table::held_by(&partition.nodes.home),
        Some(before_removal.clone())
    );

    partition.place(
        "beta",
        Troubles {
            fates: Vec::new(),
            store_fails: true,
        },
    );
    assert_eq!(Table::held_by(&partition.nodes.home), Some(before_removal));

    partition.look_after_followers(Troubles::default());
    assert_eq!(
        partition.nodes.stored.lock().version,
        partition.owner.table.version
    );
    assert_eq!(
        Table::held_by(&partition.nodes.home),
        Some(Table::of_owner(&partition.owner))
    );
    partition.assert_followers_hold_tables_of_the_owner();
}
