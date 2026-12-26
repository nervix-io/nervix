//! A partition owner's rounds against what is left of the rounds that were cut short before them,
//! against a follower whose node runs its first graphs, is out of reach or comes back meanwhile,
//! against the questions of a follower, and against a unit that restores its branches there,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a follower keeps the table its owner brought it to, whenever the
//!   news of a round that was cut short still reaches it, that a node which begins to run graphs or
//!   comes back during a round never stays at an older table than its owner's, that a node with
//!   state of a key knows the key in its new partition before the former one may forget it, that a
//!   unit never goes by a table older than its question about it, and that a unit tells the copy of
//!   a key it claimed from an outdated one whenever its node can.
//! - **Depends on.** The production owner, its rounds, the production views of both nodes, what
//!   they tell of a unit's prior claims and the model harness's Shuttle runner.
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
//! A node out of reach misses what the owner decides, and does not know that it does. The owner
//! hears of its return, and a unit on that node asks before it goes by the table.
//!
//! A node that keeps state of a key deletes it once it finds the key in no partition. The owner
//! that takes the key over answers without a node out of reach, but such a node may hear from the
//! former partition first when it is back.
//!
//! A unit's stored lifecycle can name a key that a change of the partition count moves to it. When
//! the partition got the key before the unit read that lifecycle, the unit can have claimed it. A
//! copy whose key the partition gets later is outdated. The unit can also claim a key without a
//! record of it, once the key's holder offers it, and the holder's node can hear of the key before
//! the node on which the unit restores next.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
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
        confirmation::TableAnswer,
        copy_home::HeldCopy,
        prior_claims::PriorClaim,
        tests::{at, ordered, tenant},
        transition::BranchStateKeepers,
    },
    tests::{Stored, Table, complete_table, node, owner_from, owning, served_table, service},
    *,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

const OWNER_STAYS: &str = "the owner stays on its node for the whole execution";

/// What the owner's node and the node of the partition's one follower share.
struct Nodes {
    /// The service on the owner's node, whose view the follower reads the complete table from.
    home: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    /// Whether the follower's node runs graphs. It holds no part of the partition before.
    follower_runs_graphs: AtomicBool,
    /// Whether the owner's node reaches the follower's.
    follower_in_reach: watch::Sender<bool>,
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
            follower_in_reach: watch::Sender::new(true),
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

    /// Resolves once the owner's node and the follower's reach each other.
    async fn until_within_reach(&self) {
        self.follower_in_reach
            .subscribe()
            .wait_for(|within_reach| *within_reach)
            .await
            .assured("these nodes keep the sending side");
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

    /// Resolves once the follower's node is done with everything it heard so far.
    async fn until_all_is_answered(&self) {
        let answering = std::mem::take(&mut *self.answering.lock());
        for answering in answering {
            answering.await.assured(MODEL_TASK_JOINS);
        }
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
            .take_news(&owning(), &news, |version| self.pages_of(version))
            .await
            .map_err(BranchExchangeRefusal::Operation)
    }

    /// The follower's node begins to run graphs, and reads the owner's table for the first branch
    /// it lacks.
    async fn run_first_graphs(&self) {
        self.follower_runs_graphs.store(true, Ordering::SeqCst);
        self.read_table().await;
    }

    /// The follower's node reads the owner's table by itself, for a branch it lacks, once it reaches
    /// the owner. The owner can go on to its next decision while that table is on its way.
    async fn read_table(&self) {
        self.until_within_reach().await;
        let question = self.follower.confirmation.begin_question();
        let table = served_table(&self.home);
        nervix_primitives::task::yield_now().await;
        self.follower.take_read_table(&table, question);
    }

    /// The follower's node is out of the owner's reach for a moment.
    async fn be_out_of_reach_for_a_moment(&self) {
        self.follower_in_reach.send_replace(false);
        nervix_primitives::task::yield_now().await;
        self.follower_in_reach.send_replace(true);
    }
}

/// The way from the owner's node to the follower's.
struct Way {
    nodes: Arc<Nodes>,
}

impl FollowerNews for Way {
    fn reaches(&self, _follower: &ClusterNodeName) -> bool {
        *self.nodes.follower_in_reach.borrow()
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
        let change = owner
            .place(ordered(&tenant(name)), at(accepted_at))
            .publication;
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
        let change = owner
            .place(ordered(&tenant(name)), at(accepted_at))
            .publication;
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

    /// The owner places the branch of `name` for a request, beside whatever else needs the owner.
    async fn place_beside_others(&self, name: &str, accepted_at: i64) {
        let mut guard = self.nodes.home.owner.lock().await;
        let owner = guard.as_mut().assured(OWNER_STAYS);
        let change = owner
            .place(ordered(&tenant(name)), at(accepted_at))
            .publication;
        self.nodes
            .home
            .publish_table(owner, change.as_ref(), self)
            .await
            .assured("a follower within reach answers whatever it hears");
    }

    /// The owner takes another record of `beta`, whose round still passes the follower over. The
    /// follower's node comes back, and the owner places the branch of `gamma`.
    async fn place_as_the_follower_returns(&self) {
        self.place_beside_others("beta", 3).await;
        self.nodes.follower_in_reach.send_replace(true);
        self.place_beside_others("gamma", 4).await;
    }

    /// The follower's node asks the owner whether its table is still the owner's, once it reaches
    /// the owner.
    async fn ask(&self) -> TableAnswer {
        self.nodes.until_within_reach().await;
        let held = self.nodes.follower.held_table();
        let mut guard = self.nodes.home.owner.lock().await;
        let owner = guard.as_mut().assured(OWNER_STAYS);
        self.nodes
            .home
            .confirm_table(owner, &node("node-2"), held, self)
            .await
            .assured("a follower within reach answers whatever it hears");
        TableAnswer::Confirmed
    }
}

/// The node of a follower that holds the table with the branch of `acme`, and missed the one of
/// `beta` because it was out of the owner's reach, as it still is.
async fn follower_that_missed_a_branch() -> Arc<Nodes> {
    let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
    let nodes = Arc::new(Nodes::new(home));
    let way = Way {
        nodes: nodes.clone(),
    };
    way.place(&mut owner, "acme", 1).await;
    nodes.follower_in_reach.send_replace(false);
    *nodes.home.owner.lock().await = Some(owner);
    way.place_beside_others("beta", 2).await;
    nodes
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

        nodes.until_all_is_answered().await;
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
            let change = owner
                .place(ordered(&tenant(name)), at(accepted_at))
                .publication;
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
                holding: Default::default(),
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
        let claimed = owner.admit_claimed(ordered(&moving.key), at(1), 1, moving.holder);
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

/// The follower's node comes back while the owner tells its followers of a change. The round of that
/// change passes the follower over or brings it the complete table, depending on when it is back.
/// The owner's maintenance, which hears of the return, does the rest.
fn a_return_during_a_round() {
    shuttle::future::block_on(async {
        let nodes = follower_that_missed_a_branch().await;
        // Subscribed before the return, as production's maintenance is before its first look.
        let mut returns = nodes.follower_in_reach.subscribe();
        let maintenance = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move {
                returns
                    .changed()
                    .await
                    .assured("these nodes keep the sending side");
                let mut guard = nodes.home.owner.lock().await;
                let owner = guard.as_mut().assured(OWNER_STAYS);
                let way = Way {
                    nodes: nodes.clone(),
                };
                nodes
                    .home
                    .tell_followers_behind(owner, &way)
                    .await
                    .assured("a follower within reach answers whatever it hears");
            }
        });
        let discovery = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move {
                nodes.follower_in_reach.send_replace(true);
            }
        });

        let way = Way {
            nodes: nodes.clone(),
        };
        way.place_beside_others("gamma", 3).await;
        discovery.await.assured(MODEL_TASK_JOINS);
        maintenance.await.assured(MODEL_TASK_JOINS);

        let guard = nodes.home.owner.lock().await;
        let owner = guard.as_ref().assured(OWNER_STAYS);
        assert_eq!(
            Table::held_by(&nodes.follower),
            Some(Table::of_owner(owner)),
            "the return alone brought the follower to its owner's table"
        );
        assert!(
            !nodes.home.owes_news(owner, &way),
            "the owner knows that its follower holds its table"
        );
    });
}

#[test]
fn shuttle_a_follower_that_returns_during_a_round_is_never_left_behind() {
    check_interleavings(a_return_during_a_round);
}

/// Two units on the follower's node restored branches, and ask about the table before they go by
/// it. They can share a question. The node comes back while they ask, and the owner goes on to its
/// next decisions. What brings the node the branch it missed is the owner's answer or the round of
/// a decision, whichever comes first. Neither unit goes by a table that lacks what the owner had
/// decided by the time the unit asked.
fn questions_beside_the_owners_decisions() {
    shuttle::future::block_on(async {
        let nodes = follower_that_missed_a_branch().await;
        let mut units = Vec::new();
        for _ in 0..2 {
            units.push(nervix_primitives::task::spawn({
                let nodes = nodes.clone();
                async move {
                    let decided = nodes.home.view.load().version;
                    let way = Way {
                        nodes: nodes.clone(),
                    };
                    let confirmation = &nodes.follower.confirmation;
                    confirmation
                        .confirm(confirmation.next_question(), || way.ask())
                        .await;
                    let held = nodes.follower.view.load().version;
                    assert!(
                        held >= decided,
                        "a unit goes by revision {held}, and the owner was at {decided} when the \
                         unit asked"
                    );
                }
            }));
        }

        let way = Way {
            nodes: nodes.clone(),
        };
        way.place_as_the_follower_returns().await;
        way.place_beside_others("delta", 5).await;
        for unit in units {
            unit.await.assured(MODEL_TASK_JOINS);
        }
    });
}

#[test]
fn shuttle_a_unit_never_goes_by_a_table_older_than_its_question() {
    check_interleavings(questions_beside_the_owners_decisions);
}

/// The lifetime `beta` has as the second branch its partition gets.
const BETAS_LIFETIME: u64 = 2;

/// A change of the partition count that moves `beta` to the unit of `service`'s partition.
fn transition_into(service: &ParametrizerPartitionService) -> UnitPartitionTransition {
    UnitPartitionTransition {
        parametrizer: service.subject.parametrizer.clone(),
        epoch: service.subject.epoch,
        current: RelayPartitioning::Whole,
        previous: RelayPartitioning::Whole,
        holding: Default::default(),
        unit: service.subject.unit,
    }
}

/// What a unit on the follower's node found out about its copy of `beta`.
struct RestoredCopy {
    /// Whether the node's table named the key as the unit began to read its lifecycle.
    named_before: bool,
    prior_claim: PriorClaim,
}

impl Way {
    /// A unit on the follower's node restores its branches from a lifecycle that names `beta`, in
    /// a change of the partition count that moves the key to it.
    async fn restore_a_unit(self) -> RestoredCopy {
        let runtime = Runtime::default();
        let service = &self.nodes.follower;
        runtime.install_partition_service(service);
        let table = runtime
            .table_of_claims(&service.subject.domain, &transition_into(service))
            .assured("the follower holds a table of its owner from the start");
        let named_before = service.view.load().entry(&tenant("beta")).is_some();
        // Here the unit reads its lifecycle, while the owner can go on.
        nervix_primitives::task::yield_now().await;
        let at_read = table.lifecycle_read();
        let confirmation = &service.confirmation;
        confirmation
            .confirm(confirmation.next_question(), || self.ask())
            .await;
        RestoredCopy {
            named_before,
            prior_claim: at_read
                .evidence()
                .prior_claim(&tenant("beta"), BETAS_LIFETIME),
        }
    }
}

/// The partition takes `beta` over while a unit restores from a lifecycle that names an outdated
/// copy of the key. The unit's node hears of everything the owner decides, and also reads the table
/// by itself. Unless the table named the key before the unit read its lifecycle, the unit learns
/// that it cannot have claimed the key.
fn a_restore_beside_the_takeover_of_its_key() {
    shuttle::future::block_on(async {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        let way = Way {
            nodes: nodes.clone(),
        };
        way.place(&mut owner, "acme", 1).await;
        *nodes.home.owner.lock().await = Some(owner);

        let restoring = nervix_primitives::task::spawn(
            Way {
                nodes: nodes.clone(),
            }
            .restore_a_unit(),
        );
        let reading = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move { nodes.read_table().await }
        });
        way.place_beside_others("beta", 2).await;
        let restored = restoring.await.assured(MODEL_TASK_JOINS);
        reading.await.assured(MODEL_TASK_JOINS);

        let present = nodes.home.view.load_full();
        let taken_over = present.entry(&tenant("beta"));
        assert_eq!(
            taken_over.map(|entry| entry.incarnation),
            Some(BETAS_LIFETIME)
        );
        if !restored.named_before {
            assert_eq!(
                restored.prior_claim,
                PriorClaim::Excluded,
                "the partition had yet to take the key over as the unit read its lifecycle"
            );
        }
    });
}

#[test]
fn shuttle_a_unit_never_takes_a_key_that_comes_in_as_it_restores_for_a_claimed_one() {
    check_interleavings(a_restore_beside_the_takeover_of_its_key);
}

/// A unit restores from a lifecycle that names `beta`, which it claimed before. Its node missed that
/// the partition had taken the key over. It comes back while the unit restores, and reads the table
/// by itself while the owner goes on. Whatever reaches the node first, the unit never learns that it
/// cannot have claimed the key.
fn a_restore_on_a_node_that_missed_the_takeover() {
    shuttle::future::block_on(async {
        let nodes = follower_that_missed_a_branch().await;
        let restoring = nervix_primitives::task::spawn(
            Way {
                nodes: nodes.clone(),
            }
            .restore_a_unit(),
        );
        let reading = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move { nodes.read_table().await }
        });
        let way = Way {
            nodes: nodes.clone(),
        };
        way.place_as_the_follower_returns().await;
        let restored = restoring.await.assured(MODEL_TASK_JOINS);
        reading.await.assured(MODEL_TASK_JOINS);

        assert_eq!(
            restored.prior_claim,
            PriorClaim::Possible,
            "the unit had claimed the key, and its holder may have forgotten it since"
        );
    });
}

#[test]
fn shuttle_a_unit_never_gives_up_a_key_whose_takeover_its_node_missed() {
    check_interleavings(a_restore_on_a_node_that_missed_the_takeover);
}

/// How the round about `beta` ends.
#[derive(Clone, Copy)]
enum RoundsEnd {
    /// Its request waits for it, so it ends once the follower has taken the news.
    Answered,
    /// Its request ends as soon as the news has left the owner's node.
    CutShort,
}

impl Nodes {
    /// A unit on the owner's node holds `beta`, which its partition takes over now. Resolves once
    /// that unit may offer the key to the partition's unit.
    async fn until_beta_may_be_offered(&self) {
        let runtime = Runtime::default();
        runtime.install_partition_service(&self.home);
        let domain = &self.home.subject.domain;
        let transition = transition_into(&self.home);
        let copy = HeldCopy::Branch(BETAS_LIFETIME);
        let mut created = self.home.created.subscribe();
        let used = loop {
            nervix_primitives::task::consume_budget().await;
            let named = runtime.partition_using(domain, &transition, &tenant("beta"), copy);
            if let Some(used) = named {
                break used;
            }
            created
                .changed()
                .await
                .assured("the owner's service lives as long as its node");
        };
        let table = runtime
            .announced_table(domain, &transition, used.unit)
            .await
            .assured(OWNER_STAYS);
        assert!(table.names(&used), "no other decision takes the key away");
    }
}

/// The partition takes `beta` over, and a unit on the owner's node that holds the key offers it. The
/// unit that takes the offer stores the key it claimed, and restores from that on the follower's
/// node, which also reads the table by itself. Whether that node learns of the key before or during
/// the restore, the unit never learns that it cannot have claimed the key.
fn a_restore_after_a_claim_by_an_offer(ending: RoundsEnd) {
    shuttle::future::block_on(async move {
        let (mut owner, home) = owner_from(Stored::default(), vec![node("node-2")]);
        let nodes = Arc::new(Nodes::new(home));
        let way = Way {
            nodes: nodes.clone(),
        };
        way.place(&mut owner, "acme", 1).await;
        *nodes.home.owner.lock().await = Some(owner);

        let moved = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move {
                nodes.until_beta_may_be_offered().await;
                Way { nodes }.restore_a_unit().await
            }
        });
        let reading = nervix_primitives::task::spawn({
            let nodes = nodes.clone();
            async move { nodes.read_table().await }
        });
        match ending {
            RoundsEnd::Answered => way.place_beside_others("beta", 2).await,
            RoundsEnd::CutShort => {
                let mut guard = nodes.home.owner.lock().await;
                let owner = guard.as_mut().assured(OWNER_STAYS);
                way.place_for_a_request_that_ends(owner, "beta", 2).await;
            }
        }
        let restored = moved.await.assured(MODEL_TASK_JOINS);
        reading.await.assured(MODEL_TASK_JOINS);
        assert_eq!(
            restored.prior_claim,
            PriorClaim::Possible,
            "the unit had claimed the key, and its holder may have forgotten it since"
        );
        nodes.until_all_is_answered().await;
    });
}

#[test]
fn shuttle_a_unit_never_gives_up_a_key_it_claimed_by_an_offer() {
    check_interleavings(|| a_restore_after_a_claim_by_an_offer(RoundsEnd::Answered));
}

#[test]
fn shuttle_a_unit_never_gives_up_an_offered_key_whose_round_was_cut_short() {
    check_interleavings(|| a_restore_after_a_claim_by_an_offer(RoundsEnd::CutShort));
}
