//! A branch that moves to another partition, on a node whose units look for it meanwhile, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a node never takes a branch for ended while its next partition
//!   has it, whatever the node heard of the branch and of its move, and that a unit there learns
//!   that the branch ended once it did; and the model of such a node, which the checks of whoever
//!   lists or changes the branches there share.
//! - **Depends on.** The production views of a node that follows both partitions, the look across
//!   them, the step with which a unit takes a branch over, the questions to the partitions' owners,
//!   a unit's confirmation of its lists and the model harness's Shuttle runner.
//! - **Must not know.** Connections, or how one partition takes a key over from another. The model
//!   gives the news and the answers of both owners.
//!
//! Eight partitions become four, and the branch moves from the last of the eight to the last of the
//! four. Whoever goes through the partitions in their order comes to the one the branch goes to
//! first and to the one it comes from last, and the rest of a move fits in between. The other six
//! never have the branch. This node owns them, so nobody has to answer for them, but a look needs
//! their views as well.
//!
//! What a node ends up with depends on how far the move is as an owner answers it, and on which
//! decisions the node missed before. So the move can get any number of steps further each time an
//! owner comes to a question, and the node misses several decisions in a row more often than not.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{ParametrizerPartitionEpoch, ResolvedParametrizerPartitions};
use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

use super::{
    super::{
        tests::tenant,
        transition_tests::{direct, inherited},
    },
    *,
};
use crate::runtime::{
    branch_listing::ListConfirmation,
    test_fixtures::{domain, install_unpaced_test_domain, let_the_raced_work_go_on, named, picked},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the execution when a model task panics, so no join observes one";

/// The schedules each of a check's two searches explores.
const SCHEDULES: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// The partition that has the key before the count changes.
const FORMER: Unit = Unit::partition(7);

/// The partition that the change gives the key to.
const NEXT: Unit = Unit::partition(3);

/// The other partitions, which never have the key.
const BYSTANDERS: [u32; 6] = [0, 1, 2, 4, 5, 6];

/// The lifetime the key's branch keeps in whichever partition has it.
const LIFETIME: u64 = 11;

/// The key, which the last of eight partitions has.
pub(in crate::runtime) fn moving_key() -> BranchKey {
    tenant("mu")
}

/// How the change moves the key, and what the model's node knows of its branch before.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct Beginning {
    /// How the parametrizer gets its partitions.
    partitions: fn(u16) -> ResolvedParametrizerPartitions,
    /// Whether the node was out of reach as the branch began, so that no view of it names one.
    misses_the_branch: bool,
}

impl Beginning {
    /// Each way a parametrizer gets its partitions, on a node that knows of the branch and on one
    /// that does not.
    pub(in crate::runtime) const ALL: [Self; 4] = [
        Self::new(direct, false),
        Self::new(direct, true),
        Self::new(inherited, false),
        Self::new(inherited, true),
    ];

    const fn new(
        partitions: fn(u16) -> ResolvedParametrizerPartitions,
        misses_the_branch: bool,
    ) -> Self {
        Self {
            partitions,
            misses_the_branch,
        }
    }

    /// The change of the count, as the control plane commits it.
    pub(in crate::runtime) fn epoch(self) -> ParametrizerPartitionEpoch {
        ParametrizerPartitionEpoch::changed(None, (self.partitions)(8), (self.partitions)(4))
    }

    /// Whether the node knew of the branch before it moved.
    pub(in crate::runtime) fn knows_the_branch(self) -> bool {
        !self.misses_the_branch
    }
}

/// What a partition has of the key's branch.
#[derive(Clone, Copy)]
enum OwnedBranch {
    Absent,
    Living,
    /// The partition released it to the next one, which has yet to have this one forget it.
    Leaving,
}

/// A partition's table as its owner has it, on another node.
#[derive(Clone, Copy)]
struct OwnedTable {
    version: u64,
    branch: OwnedBranch,
}

/// What this node gets of a decision that a partition's owner takes.
#[derive(Clone, Copy)]
pub(in crate::runtime) enum News {
    /// The decision itself. A node that missed an earlier one gets the complete table after all.
    Decision,
    /// The complete table, as the node was out of reach for a moment.
    Table,
    /// Nothing, as it stays out of reach.
    Nothing,
}

impl News {
    /// What a schedule picks from. Only a node that misses several decisions in a row can lose a
    /// branch, so most of the picks are nothing.
    const PICKS: [Self; 5] = [
        Self::Decision,
        Self::Table,
        Self::Nothing,
        Self::Nothing,
        Self::Nothing,
    ];

    /// Whatever the schedule picks.
    pub(in crate::runtime) fn any() -> Self {
        picked(&Self::PICKS)
    }
}

/// A partition whose owner is on another node, and what this node has of it.
struct Followed {
    /// This node's service of the partition.
    here: TestBranchPartition,
    /// The owner decides, and answers a question, while it holds this lock.
    owned: Mutex<OwnedTable>,
}

impl Followed {
    /// The owner brings this node its complete table.
    async fn bring(&self, table: &OwnedTable) {
        let key = moving_key();
        match table.branch {
            OwnedBranch::Absent => self.here.receive_complete_table(table.version, []).await,
            OwnedBranch::Living => {
                self.here
                    .receive_complete_table(table.version, [(key, LIFETIME)])
                    .await;
            }
            OwnedBranch::Leaving => {
                self.here
                    .receive_table_of_a_leaving_branch(table.version, &key, LIFETIME)
                    .await;
            }
        }
    }

    /// The owner takes `decision` about the key's branch, and this node gets `news` of it.
    async fn decide(&self, runtime: &Runtime, decision: BranchDecisionKind, news: News) {
        let mut table = self.owned.lock().await;
        let follows = table.version;
        table.version = follows
            .checked_add(1)
            .assured("the model's owners decide a handful of times");
        table.branch = match decision {
            BranchDecisionKind::Create | BranchDecisionKind::Keep => OwnedBranch::Living,
            BranchDecisionKind::Release | BranchDecisionKind::Drain => OwnedBranch::Leaving,
            BranchDecisionKind::Record => table.branch,
            BranchDecisionKind::Remove => OwnedBranch::Absent,
        };
        match news {
            News::Decision => {
                if !self.hear(runtime, decision, follows, table.version).await {
                    self.bring(&table).await;
                }
            }
            News::Table => self.bring(&table).await,
            News::Nothing => {}
        }
    }

    /// The owner tells this node of `decision`, which made the table that `follows` was the version
    /// of `version`. Returns whether the node has that table then.
    async fn hear(
        &self,
        runtime: &Runtime,
        decision: BranchDecisionKind,
        follows: u64,
        version: u64,
    ) -> bool {
        let service = &self.here.service;
        let news = BranchPublicationRequest::Publish(BranchTablePublication {
            subject: service.subject.clone(),
            follows,
            version,
            changes: vec![BranchDecisionChange {
                key: BranchKey::to_remote_key(&Some(moving_key())),
                incarnation: LIFETIME,
                kind: decision,
                wasm: BranchWasmStates::none(),
            }],
        });
        let held = runtime
            .answer_branch_publication(&service.scheduled_owner, news)
            .await
            .assured("this node follows the partition of the owner that tells it");
        held.version == Some(version)
    }

    /// The owner reaches this node again, and brings it the table if the node missed a decision.
    async fn reach(&self) {
        let table = self.owned.lock().await;
        if self.here.service.view.load().version != table.version {
            self.bring(&table).await;
        }
    }

    /// Answers this node's questions about the table for as long as the model lets it, by the
    /// owner's word where the node has the owner's table, and with that table otherwise. The branch
    /// can get further on its `moving` before the owner comes to a question.
    async fn answer_questions(&self, moving: &BranchMove) {
        let service = &self.here.service;
        loop {
            nervix_primitives::task::consume_budget().await;
            let asked = service.confirmation.until_unanswered().await;
            let_the_raced_work_go_on().await;
            for _ in 0..picked(&[0, 1, 2, 3]) {
                nervix_primitives::task::consume_budget().await;
                moving.take_a_step().await;
            }
            let table = self.owned.lock().await;
            if service.view.load().version == table.version {
                service.confirmation.owner_answered(asked);
            } else {
                self.bring(&table).await;
            }
        }
    }
}

/// A step of the branch's move.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MoveStep {
    /// The former partition releases the branch.
    Release,
    /// The next one takes it over.
    TakeOver,
    /// Only then the former one forgets it.
    Forget,
}

impl MoveStep {
    fn following(self) -> Option<Self> {
        match self {
            Self::Release => Some(Self::TakeOver),
            Self::TakeOver => Some(Self::Forget),
            Self::Forget => None,
        }
    }
}

/// The step of the branch's move that comes next, and what the node gets of each.
#[derive(Clone, Copy)]
struct DueStep {
    step: MoveStep,
    news: fn() -> News,
}

/// The branch's move, which the partitions' owners go through step by step. Whoever comes first
/// takes the next step: the one who moves the branch, or an owner on its way to a question.
struct BranchMove {
    runtime: Runtime,
    former: Arc<Followed>,
    next: Arc<Followed>,
    /// The next step, or nothing before the move began and once it is over. Whoever takes the step
    /// holds this until it is taken.
    due: Mutex<Option<DueStep>>,
}

impl BranchMove {
    /// The branch begins to move, and the node gets of each decision what `news` picks.
    async fn begin(&self, news: fn() -> News) {
        *self.due.lock().await = Some(DueStep {
            step: MoveStep::Release,
            news,
        });
    }

    /// The owner whose turn it is takes the next step, if one is due.
    async fn take_a_step(&self) {
        let mut due = self.due.lock().await;
        let Some(DueStep { step, news }) = *due else {
            return;
        };
        let (partition, decision) = match step {
            MoveStep::Release => (&self.former, BranchDecisionKind::Release),
            MoveStep::TakeOver => (&self.next, BranchDecisionKind::Create),
            MoveStep::Forget => (&self.former, BranchDecisionKind::Remove),
        };
        partition.decide(&self.runtime, decision, news()).await;
        *due = step.following().map(|step| DueStep { step, news });
    }

    /// Returns once the next partition has the branch.
    async fn hand_over(&self) {
        while self
            .due
            .lock()
            .await
            .is_some_and(|due| due.step != MoveStep::Forget)
        {
            nervix_primitives::task::consume_budget().await;
            let_the_raced_work_go_on().await;
            self.take_a_step().await;
        }
    }

    /// Returns once the former partition has forgotten the branch, after [`Self::hand_over`].
    async fn finish(&self) {
        let_the_raced_work_go_on().await;
        self.take_a_step().await;
    }
}

/// A node that follows both partitions the key can be in, as the count shrinks from eight to four.
pub(in crate::runtime) struct FollowingNode {
    pub(in crate::runtime) runtime: Runtime,
    domain: DomainName,
    /// The change, as the unit of the former partition takes part in it.
    transition: UnitPartitionTransition,
    /// This node's own partitions.
    bystanders: Vec<TestBranchPartition>,
    former: Arc<Followed>,
    next: Arc<Followed>,
    moving: Arc<BranchMove>,
    /// The owners' answers, which end with the node.
    _answering: [AbortOnDropHandle<()>; 2],
}

impl FollowingNode {
    /// The former partition has the branch. The node knows both partitions' tables, except that it
    /// may have missed the `beginning` of the branch.
    pub(in crate::runtime) async fn start(beginning: Beginning) -> Self {
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain("default"));
        Self::start_on(runtime, domain("default"), named("by_tenant"), beginning).await
    }

    /// The same on a node of `runtime`, for the partitions of `parametrizer` in `domain`.
    pub(in crate::runtime) async fn start_on(
        runtime: Runtime,
        domain: DomainName,
        parametrizer: ParametrizerName,
        beginning: Beginning,
    ) -> Self {
        let Beginning {
            partitions,
            misses_the_branch,
        } = beginning;
        let transition = UnitPartitionTransition {
            parametrizer,
            epoch: beginning.epoch().number,
            current: RelayPartitioning::of_partitions(partitions(4)),
            previous: RelayPartitioning::of_partitions(partitions(8)),
            holding: Default::default(),
            unit: FORMER,
        };
        let mut bystanders = Vec::new();
        for number in BYSTANDERS {
            let bystander = runtime.install_test_owned_branch_partition_of_epoch(
                &domain,
                &transition.parametrizer,
                Unit::partition(number),
                transition.epoch,
                named("node-1"),
            );
            bystander.enter_transition(&runtime, &transition);
            bystanders.push(bystander);
        }
        let follow = async |unit: Unit, known: OwnedTable, owned: OwnedTable| {
            let here = runtime.install_test_branch_partition_of_epoch(
                &domain,
                &transition.parametrizer,
                unit,
                transition.epoch,
                named("node-2"),
            );
            let followed = Followed {
                here,
                owned: Mutex::new(owned),
            };
            followed.bring(&known).await;
            followed.here.enter_transition(&runtime, &transition);
            Arc::new(followed)
        };
        let empty = OwnedTable {
            version: 1,
            branch: OwnedBranch::Absent,
        };
        let begun = OwnedTable {
            version: 2,
            branch: OwnedBranch::Living,
        };
        let known = if misses_the_branch { empty } else { begun };
        let former = follow(FORMER, known, begun).await;
        let next = follow(NEXT, empty, empty).await;
        let moving = Arc::new(BranchMove {
            runtime: runtime.clone(),
            former: former.clone(),
            next: next.clone(),
            due: Mutex::new(None),
        });
        let answering = [&former, &next].map(|partition| {
            let partition = partition.clone();
            let moving = moving.clone();
            AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
                partition.answer_questions(&moving).await;
            }))
        });
        Self {
            runtime,
            domain,
            transition,
            bystanders,
            former,
            next,
            moving,
            _answering: answering,
        }
    }

    /// The change, as the unit of the partition that gets the branch takes part in it.
    pub(in crate::runtime) fn change_of_next(&self) -> UnitPartitionTransition {
        let mut change = self.transition.clone();
        change.unit = NEXT;
        change
    }

    /// What this node's views say about the key's branch. While they leave it open, the node finds
    /// out where the branch went.
    pub(in crate::runtime) fn look(&self) -> Option<bool> {
        self.runtime.branch_partition_views_hold_key(
            &self.domain,
            &self.transition.parametrizer,
            &self.transition,
            &moving_key(),
        )
    }

    /// Waits as a unit of the next partition does until this node's views say that the branch is
    /// gone. The unit looks again only when its own partition's view has news.
    async fn until_gone(&self) {
        let mut changes = self.next.here.service.changes();
        while self.look() != Some(false) {
            nervix_primitives::task::consume_budget().await;
            changes
                .changed()
                .await
                .assured("the node keeps the partition's service");
        }
    }

    /// The branch moves to its next partition, and the node gets of each decision what `news`
    /// picks.
    async fn move_branch(&self, news: fn() -> News) {
        self.moving.begin(news).await;
        self.moving.hand_over().await;
        self.moving.finish().await;
    }

    /// The branch moves as in [`Self::move_branch`], and the unit of its next partition, which runs
    /// on this node, takes over what the branch keeps. It says so in `takes_over` before it asks the
    /// unit that has the branch, which can give it up from then on.
    ///
    /// Where the count tells which partition gets the key, the unit can ask at any time. Otherwise
    /// a record of the key is what leads the unit to it, and none arrives before the partition has
    /// the branch.
    pub(in crate::runtime) async fn move_branch_into_unit(
        node: Arc<Self>,
        news: fn() -> News,
        takes_over: Arc<AtomicBool>,
    ) {
        let take_over = {
            let node = node.clone();
            async move {
                let_the_raced_work_go_on().await;
                node.runtime.expect_taken_branch(
                    &node.domain,
                    &node.change_of_next(),
                    &moving_key(),
                );
                takes_over.store(true, Ordering::SeqCst);
            }
        };
        node.moving.begin(news).await;
        let taking = if node.transition.needs_key_lookup() {
            node.moving.hand_over().await;
            nervix_primitives::task::spawn(take_over)
        } else {
            let taking = nervix_primitives::task::spawn(take_over);
            node.moving.hand_over().await;
            taking
        };
        node.moving.finish().await;
        taking.await.assured(MODEL_TASK_JOINS);
    }

    /// The next partition ends the branch, and `node` learns that it ended.
    async fn end_branch(node: &Arc<Self>) {
        let ending = nervix_primitives::task::spawn({
            let node = node.clone();
            async move {
                node.next
                    .decide(&node.runtime, BranchDecisionKind::Remove, News::Decision)
                    .await;
            }
        });
        node.until_gone().await;
        ending.await.assured(MODEL_TASK_JOINS);
    }

    /// Ends what the node runs beside the model's own tasks.
    pub(in crate::runtime) fn stop(&self) {
        for bystander in &self.bystanders {
            bystander.service.leave_transition();
        }
        for followed in [&self.former, &self.next] {
            followed.here.service.leave_transition();
        }
    }
}

/// A unit looks for the branch while it moves, on a node that gets of each decision what `news`
/// picks, and never finds that it ended, also once the former partition's owner reaches the node
/// again. Later the branch does end, and the unit finds that out.
fn a_unit_looks_for_a_branch_that_moves(news: fn() -> News) {
    shuttle::future::block_on(async move {
        let node = Arc::new(FollowingNode::start(Beginning::new(direct, false)).await);
        let moving = nervix_primitives::task::spawn({
            let node = node.clone();
            async move { node.move_branch(news).await }
        });
        let looking = nervix_primitives::task::spawn({
            let node = node.clone();
            async move {
                let_the_raced_work_go_on().await;
                for _ in 0..3 {
                    assert_ne!(
                        node.look(),
                        Some(false),
                        "the branch goes on, in one partition or the other"
                    );
                    nervix_primitives::task::yield_now().await;
                }
            }
        });
        moving.await.assured(MODEL_TASK_JOINS);
        looking.await.assured(MODEL_TASK_JOINS);
        node.former.reach().await;
        assert_ne!(
            node.look(),
            Some(false),
            "the next partition has the branch"
        );
        FollowingNode::end_branch(&node).await;
        node.stop();
    });
}

/// The node was out of reach as the branch began, so none of its views names the branch, and a unit
/// goes on with what a copy held of it. The branch moves while the owners answer the unit, on a node
/// that gets of each decision what the schedule picks. Whenever the unit goes by the views, it does
/// not find that the branch ended, also once the former partition's owner reaches the node again and
/// its table names the branch no more. Later the branch does end, and the unit finds that out.
fn a_unit_asks_about_a_branch_that_moves() {
    shuttle::future::block_on(async move {
        let node = Arc::new(FollowingNode::start(Beginning::new(direct, true)).await);
        let mut confirmation = ListConfirmation::ask(
            &node.runtime,
            &node.domain,
            &node.transition.parametrizer,
            FORMER,
            Some(&node.transition),
        );
        let moving = nervix_primitives::task::spawn({
            let node = node.clone();
            async move {
                let_the_raced_work_go_on().await;
                node.move_branch(News::any).await;
            }
        });
        let finds_it_ended = |confirmation: &ListConfirmation| {
            confirmation.every_list_decides() && node.look() == Some(false)
        };
        while !confirmation.is_settled() {
            nervix_primitives::task::consume_budget().await;
            assert!(!finds_it_ended(&confirmation));
            confirmation.progressed().await;
        }
        assert!(!finds_it_ended(&confirmation));
        moving.await.assured(MODEL_TASK_JOINS);
        assert!(!finds_it_ended(&confirmation));
        node.former.reach().await;
        assert!(!finds_it_ended(&confirmation));
        FollowingNode::end_branch(&node).await;
        node.stop();
    });
}

#[test]
fn shuttle_a_look_that_a_move_interrupts_never_takes_the_branch_for_ended() {
    let model = || a_unit_looks_for_a_branch_that_moves(|| News::Decision);
    check_random(model, SCHEDULES);
    check_pct(model, SCHEDULES, PCT_DEPTH);
}

#[test]
fn shuttle_a_node_that_misses_news_of_a_move_never_takes_the_branch_for_ended() {
    let model = || a_unit_looks_for_a_branch_that_moves(News::any);
    check_random(model, SCHEDULES);
    check_pct(model, SCHEDULES, PCT_DEPTH);
}

#[test]
fn shuttle_a_unit_that_asks_during_a_move_never_takes_the_branch_for_ended() {
    check_random(a_unit_asks_about_a_branch_that_moves, SCHEDULES);
    check_pct(a_unit_asks_about_a_branch_that_moves, SCHEDULES, PCT_DEPTH);
}
