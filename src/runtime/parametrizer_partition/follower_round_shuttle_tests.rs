//! A partition owner's rounds against what is left of the rounds that were cut short before them,
//! and against a follower whose node runs its first graphs or is out of reach meanwhile, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a follower keeps the table its owner brought it to, whenever the
//!   news of a round that was cut short still reaches it; that a node which begins to run graphs
//!   during a round never stays at an older table than its owner's; and that a node with state of a
//!   key knows the key in its new partition before the former one may forget it.
//! - **Depends on.** The production owner, its rounds, the production views of both nodes and the
//!   model harness's Shuttle runner.
//! - **Must not know.** Connections, sockets, or whose request a round ended with.
//!
//! A round ends with the request it serves. The follower's node may only then begin with the news
//! that round sent, or still be reading the complete table it announced, while the owner has gone
//! on to its next decision.
//!
//! A node that runs no graph holds no part of a partition, and the owner answers without it. Once
//! it runs graphs, it can read the owner's table by itself, while the owner still goes by what the
//! node answered before.
//!
//! A node that keeps state of a key deletes it once it finds the key in no partition. The owner that
//! takes the key over answers without a node out of reach, but such a node may hear from the former
//! partition first when it is back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::ResolvedParametrizerPartitions;
use nervix_primitives::{
    sync::{
        atomic::{AtomicBool, Ordering},
        oneshot, watch,
    },
    task::JoinHandle,
};
use nervix_recovery::Discarded as _;
use nonzero_ext::nonzero;

use super::{
    super::{
        tests::{at, tenant},
        transition::BranchStateKeepers,
    },
    tests::{Stored, Table, complete_table, node, owner_from, owning, service},
    *,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// What the owner's node and the node of the partition's one follower share.
struct Nodes {
    /// The service on the owner's node, whose view the follower reads the complete table from.
    home: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    /// Whether the follower's node runs graphs. It holds no part of the partition before.
    follower_runs_graphs: AtomicBool,
    follower_within_reach: AtomicBool,
    /// Told when the news of the round that runs, or the pages of the table it announced, have left
    /// the owner's node.
    leaving: blocking::Mutex<Option<oneshot::Sender<()>>>,
    /// Whether pages that left the owner's node arrive, or are still on their way.
    pages_arrive: watch::Sender<bool>,
    /// The tasks on which the follower's node answers what it hears, one for each message.
    answering: blocking::Mutex<Vec<JoinHandle<()>>>,
}

impl Nodes {
    fn new(home: Arc<ParametrizerPartitionService>) -> Self {
        Self {
            home,
            follower: service(None),
            follower_runs_graphs: AtomicBool::new(true),
            follower_within_reach: AtomicBool::new(true),
            leaving: blocking::Mutex::default(),
            pages_arrive: watch::Sender::new(false),
            answering: blocking::Mutex::default(),
        }
    }

    /// Await what leaves the owner's node in the round that starts now.
    fn first_to_leave(&self) -> oneshot::Receiver<()> {
        let (leaving, left) = oneshot::channel();
        *self.leaving.lock() = Some(leaving);
        left
    }

    fn left(&self) {
        if let Some(leaving) = self.leaving.lock().take() {
            leaving
                .send(())
                .discarded("the round ended before its news left");
        }
    }

    /// The pages of the owner's table at `version`, once they arrive.
    async fn pages_of(
        &self,
        version: u64,
    ) -> error_stack::Result<BranchTableView, BranchOwnershipError> {
        let table = complete_table(&self.home, version);
        self.left();
        self.pages_arrive
            .subscribe()
            .wait_for(|arrive| *arrive)
            .await
            .assured("these nodes keep the sending side");
        table
    }

    /// What the follower's node answers to `news` of the owner.
    async fn answer(
        &self,
        news: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, BranchExchangeRefusal> {
        if !self.follower_runs_graphs.load(Ordering::SeqCst) {
            return Err(BranchExchangeRefusal::RunsNoGraph);
        }
        self.follower
            .take_news(&owning(), news, |version| self.pages_of(version))
            .await
            .map_err(BranchExchangeRefusal::Operation)
    }

    /// The follower's node begins to run graphs, and reads the owner's table for the first branch
    /// it lacks. The owner can go on to its next decision while that table is on its way.
    async fn run_first_graphs(&self) {
        self.follower_runs_graphs.store(true, Ordering::SeqCst);
        let table = self.home.view.load_full();
        nervix_primitives::task::yield_now().await;
        self.follower.replace_view((*table).clone());
    }

    /// The follower's node is out of the owner's reach for a moment.
    async fn be_out_of_reach_for_a_moment(&self) {
        self.follower_within_reach.store(false, Ordering::SeqCst);
        nervix_primitives::task::yield_now().await;
        self.follower_within_reach.store(true, Ordering::SeqCst);
    }
}

/// The way from the owner's node to the follower's.
struct Way {
    nodes: Arc<Nodes>,
}

impl FollowerNews for Way {
    fn reaches(&self, _follower: &ClusterNodeName) -> bool {
        self.nodes.follower_within_reach.load(Ordering::SeqCst)
    }

    fn store(&self, _owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure> {
        Ok(())
    }

    async fn tell(
        &self,
        _follower: &ClusterNodeName,
        news: BranchPublicationRequest,
    ) -> Result<HeldBranchTable, BranchExchangeRefusal> {
        let (answer, answered) = oneshot::channel();
        if matches!(news, BranchPublicationRequest::Publish(_)) {
            self.nodes.left();
        }
        let nodes = self.nodes.clone();
        let answering = nervix_primitives::task::spawn(async move {
            answer
                .send(nodes.answer(news).await)
                .discarded("the round that sent this news was cut short");
        });
        self.nodes.answering.lock().push(answering);
        answered.await.assured(MODEL_TASK_JOINS)
    }
}

impl Way {
    /// The owner places the branch of `name` for a request that ends as soon as the news of it has
    /// left the owner's node, whether or not the follower answered by then.
    async fn place_for_a_request_that_ends(
        &self,
        owner: &mut ParametrizerPartition,
        name: &str,
        accepted_at: i64,
    ) {
        let change = owner.place(tenant(name), at(accepted_at)).publication;
        let left = self.nodes.first_to_leave();
        nervix_primitives::select! {
            biased;
            told = self.nodes.home.publish_table(owner, change.as_ref(), self) => {
                told.assured("the follower answers whatever it hears");
            }
            left = left => left.assured("every round has news to tell"),
        }
    }

    /// The owner places the branch of `name` for a request that waits for its answer. Once the news
    /// of it has left, every page that is still on its way arrives.
    async fn place(&self, owner: &mut ParametrizerPartition, name: &str, accepted_at: i64) {
        let change = owner.place(tenant(name), at(accepted_at)).publication;
        let left = self.nodes.first_to_leave();
        let arrive = async {
            left.await.assured("every round has news to tell");
            self.nodes.pages_arrive.send_replace(true);
        };
        let round = self.nodes.home.publish_table(owner, change.as_ref(), self);
        let (told, ()) = futures_util::join!(round, arrive);
        told.assured("the follower answers whatever it hears");
        assert_eq!(
            Table::held_by(&self.nodes.follower),
            Some(Table::of_owner(owner)),
            "a round that was not cut short leaves the follower with the owner's table"
        );
    }
}

/// Two rounds end with the requests they serve. They leave behind a change the follower has yet to
/// take, and a complete table whose pages are still on their way. All of it arrives while the
/// owner's next two rounds bring the follower its later tables. Each of those rounds leaves the
/// follower with the owner's table, and nothing that arrives late takes it away.
fn rounds_against_the_remains_of_rounds_cut_short() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        let way = Way {
            nodes: nodes.clone(),
        };
        way.place(&mut owner, "acme", 1).await;

        nodes.pages_arrive.send_replace(false);
        way.place_for_a_request_that_ends(&mut owner, "beta", 2)
            .await;
        way.place_for_a_request_that_ends(&mut owner, "gamma", 3)
            .await;

        way.place(&mut owner, "delta", 4).await;
        way.place(&mut owner, "acme", 5).await;

        let answering = std::mem::take(&mut *nodes.answering.lock());
        for answering in answering {
            answering.await.assured(MODEL_TASK_JOINS);
        }
        assert_eq!(
            Table::held_by(&nodes.follower),
            Some(Table::of_owner(&owner)),
            "nothing that arrived late took the owner's table away"
        );
    });
}

#[test]
fn shuttle_late_news_of_rounds_cut_short_never_takes_back_later_news() {
    check_interleavings(rounds_against_the_remains_of_rounds_cut_short);
}

/// The follower's node begins to run graphs, and reads the owner's table by itself, while the owner
/// tells its followers of two changes. No round fails. Whatever table the follower holds after that
/// is the owner's present one, and the owner's own look brings it to a follower without one.
fn rounds_around_the_first_graphs_of_a_follower() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        nodes.pages_arrive.send_replace(true);
        nodes.follower_runs_graphs.store(false, Ordering::SeqCst);
        let way = Way {
            nodes: nodes.clone(),
        };

        let starting = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move { nodes.run_first_graphs().await }
        });
        for (name, accepted_at) in [("acme", 1), ("beta", 2)] {
            let change = owner.place(tenant(name), at(accepted_at)).publication;
            nodes
                .home
                .publish_table(&mut owner, change.as_ref(), &way)
                .await
                .assured("a follower that runs no graph fails no round");
        }
        starting.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            Table::held_by(&nodes.follower),
            Some(Table::of_owner(&owner)),
            "a node that runs graphs is not left at an older table than its owner's"
        );

        if nodes.home.owes_news(&owner, &way) {
            nodes
                .home
                .publish_table(&mut owner, None, &way)
                .await
                .assured("the follower answers whatever it hears");
        }
        assert!(
            !nodes.home.owes_news(&owner, &way),
            "the owner knows that its follower runs graphs"
        );
    });
}

#[test]
fn shuttle_a_follower_that_runs_its_first_graphs_is_never_left_behind() {
    check_interleavings(rounds_around_the_first_graphs_of_a_follower);
}

/// A key that `owner` takes over from partition `holder` when the count changes from two partitions
/// to one. The follower's node keeps state of the key in the unit of its former partition.
struct Takeover {
    key: BranchKey,
    holder: Unit,
}

impl Takeover {
    fn begin(owner: &mut ParametrizerPartition) -> Self {
        let holder = Unit::partition(1);
        let mut keepers = BranchStateKeepers::default();
        keepers.add(holder, node("node-2"));
        let subject = owner.subject.clone();
        owner.transition = Some(OwnerTransition::begin(
            &Runtime::default(),
            &subject,
            UnitPartitionTransition {
                parametrizer: subject.parametrizer.clone(),
                epoch: subject.epoch,
                current: RelayPartitioning::Whole,
                previous: RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                    nonzero!(2u16),
                )),
                unit: subject.unit,
            },
            Arc::new(keepers),
            &owner.registry,
        ));
        Self {
            key: tenant("beta"),
            holder,
        }
    }

    /// Whether the former partition may forget the key now.
    fn may_be_forgotten(&self, owner: &ParametrizerPartition, way: &Way) -> bool {
        way.nodes
            .home
            .former_partition_may_forget(owner, self.holder, way)
    }

    /// If the former partition may forget the key now, the follower's node can hear of that at any
    /// moment. So it has to know the key in its new partition already.
    fn is_not_lost(&self, owner: &ParametrizerPartition, way: &Way) {
        if self.may_be_forgotten(owner, way) {
            assert!(
                way.nodes.follower.view.load().entry(&self.key).is_some(),
                "a node with state of a key would find it in neither partition, and delete it"
            );
        }
    }
}

/// The owner takes a key over while the follower's node is out of reach for a moment, and a request
/// whose round is cut short places another branch right after that. Whenever the former partition may
/// forget the key, the follower's node knows it in its new partition. Once the node is back, the
/// owner's own look is enough to let the former partition forget the key.
fn a_takeover_while_a_node_with_state_is_out_of_reach() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        nodes.pages_arrive.send_replace(true);
        let way = Way {
            nodes: nodes.clone(),
        };
        let moving = Takeover::begin(&mut owner);
        // A node that knows no table of a partition finds no key missing, and deletes nothing.
        way.place(&mut owner, "acme", 1).await;

        let absence = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move { nodes.be_out_of_reach_for_a_moment().await }
        });
        let claimed = owner.admit_claimed(moving.key.clone(), at(1), 1, moving.holder);
        nodes
            .home
            .publish_table(&mut owner, Some(&claimed), &way)
            .await
            .assured("the follower answers whatever it hears");
        moving.is_not_lost(&owner, &way);
        way.place_for_a_request_that_ends(&mut owner, "gamma", 2)
            .await;
        moving.is_not_lost(&owner, &way);
        absence.await.assured(MODEL_TASK_JOINS);

        if nodes.home.owes_news(&owner, &way) {
            nodes
                .home
                .publish_table(&mut owner, None, &way)
                .await
                .assured("the follower answers whatever it hears");
        }
        moving.is_not_lost(&owner, &way);
        assert!(
            moving.may_be_forgotten(&owner, &way),
            "a node that is back holds the forget back only until it has the owner's table"
        );
    });
}

#[test]
fn shuttle_a_former_partition_keeps_a_key_until_a_node_with_its_state_knows_the_new_one() {
    check_interleavings(a_takeover_while_a_node_with_state_is_out_of_reach);
}
