//! A branch that moves to another partition, on a node whose units look for it meanwhile, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that a node never takes a branch for ended while its next partition
//!   has it, whatever the node heard of the branch and of its move, and that a unit there learns
//!   that the branch ended once it did.
//! - **Depends on.** The production views of a node that follows both partitions, the look across
//!   them, the questions to their owners, a unit's confirmation of its lists and the model
//!   harness's Shuttle runner.
//! - **Must not know.** Connections, or how one partition takes a key over from another. The model
//!   gives the news and the answers of both owners.
//!
//! Eight partitions become one, and the branch moves from the last of the eight to the one that is
//! left. A look reads the views in the order of the partitions, so it reads the one the branch goes
//! to first and the one it comes from last, and the rest of a move fits in between. The other seven
//! never have the branch. This node owns them, so nobody has to answer for them, but a look needs
//! their views as well.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::ResolvedParametrizerPartitions;
use nonzero_ext::nonzero;

use super::{super::tests::tenant, *};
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

/// The other partitions of that count, which never have the key.
const BYSTANDERS: std::ops::Range<u32> = 0..7;

/// The partition that the change gives the key to.
const NEXT: Unit = Unit::SINGLE;

/// The lifetime the key's branch keeps in whichever partition has it.
const LIFETIME: u64 = 11;

/// The key, which the last of eight partitions has.
fn moving_key() -> BranchKey {
    tenant("mu")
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
enum News {
    /// The decision itself. A node that missed an earlier one gets the complete table after all.
    Decision,
    /// The complete table, as the node was out of reach for a moment.
    Table,
    /// Nothing, as it stays out of reach.
    Nothing,
}

impl News {
    const ALL: [Self; 3] = [Self::Decision, Self::Table, Self::Nothing];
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
    /// can get further on its move before the owner comes to a question.
    async fn answer_questions(&self) {
        let service = &self.here.service;
        loop {
            nervix_primitives::task::consume_budget().await;
            let asked = service.confirmation.until_unanswered().await;
            let_the_raced_work_go_on().await;
            let table = self.owned.lock().await;
            if service.view.load().version == table.version {
                service.confirmation.owner_answered(asked);
            } else {
                self.bring(&table).await;
            }
        }
    }
}

/// A node that follows both partitions the key can be in, as the count shrinks from eight to one.
struct FollowingNode {
    runtime: Runtime,
    transition: UnitPartitionTransition,
    /// This node's own partitions.
    bystanders: Vec<TestBranchPartition>,
    former: Arc<Followed>,
    next: Arc<Followed>,
    /// The owners' answers, which end with the node.
    _answering: [AbortOnDropHandle<()>; 2],
}

impl FollowingNode {
    /// The former partition has the branch. The node knows both partitions' tables, except that it
    /// `misses_the_beginning` of the branch if so.
    async fn start(misses_the_beginning: bool) -> Self {
        let runtime = Runtime::default();
        install_unpaced_test_domain(&runtime, &domain("default"));
        let partitioning =
            |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count));
        let transition = UnitPartitionTransition {
            parametrizer: named("by_tenant"),
            epoch: PartitionEpochNumber::FIRST,
            current: partitioning(nonzero!(1u16)),
            previous: partitioning(nonzero!(8u16)),
            holding: Default::default(),
            unit: FORMER,
        };
        let mut bystanders = Vec::new();
        for number in BYSTANDERS {
            let bystander = runtime.install_test_owned_branch_partition(
                &domain("default"),
                &transition.parametrizer,
                Unit::partition(number),
                named("node-1"),
            );
            bystander.enter_transition(&runtime, &transition);
            bystanders.push(bystander);
        }
        let follow = async |unit: Unit, known: OwnedTable, owned: OwnedTable| {
            let here = runtime.install_test_branch_partition_without_table(
                &domain("default"),
                &transition.parametrizer,
                unit,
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
        let known = if misses_the_beginning { empty } else { begun };
        let former = follow(FORMER, known, begun).await;
        let next = follow(NEXT, empty, empty).await;
        let answering = [&former, &next].map(|partition| {
            let partition = partition.clone();
            AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
                partition.answer_questions().await;
            }))
        });
        Self {
            runtime,
            transition,
            bystanders,
            former,
            next,
            _answering: answering,
        }
    }

    /// What this node's views say about the key's branch.
    fn look(&self) -> Option<bool> {
        self.runtime.branch_partition_views_hold_key(
            &domain("default"),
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

    /// The former partition releases the branch, the next one takes it over, and only then the
    /// former one forgets it. The node gets of each decision what `news` picks.
    async fn move_branch(&self, news: fn() -> News) {
        self.former
            .decide(&self.runtime, BranchDecisionKind::Release, news())
            .await;
        self.next
            .decide(&self.runtime, BranchDecisionKind::Create, news())
            .await;
        self.former
            .decide(&self.runtime, BranchDecisionKind::Remove, news())
            .await;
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
    fn stop(&self) {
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
        let node = Arc::new(FollowingNode::start(false).await);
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
        let node = Arc::new(FollowingNode::start(true).await);
        let mut confirmation = ListConfirmation::ask(
            &node.runtime,
            &domain("default"),
            &node.transition.parametrizer,
            FORMER,
            Some(&node.transition),
        );
        let moving = nervix_primitives::task::spawn({
            let node = node.clone();
            async move {
                let_the_raced_work_go_on().await;
                node.move_branch(|| picked(&News::ALL)).await;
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
    let model = || a_unit_looks_for_a_branch_that_moves(|| picked(&News::ALL));
    check_random(model, SCHEDULES);
    check_pct(model, SCHEDULES, PCT_DEPTH);
}

#[test]
fn shuttle_a_unit_that_asks_during_a_move_never_takes_the_branch_for_ended() {
    check_random(a_unit_asks_about_a_branch_that_moves, SCHEDULES);
    check_pct(a_unit_asks_about_a_branch_that_moves, SCHEDULES, PCT_DEPTH);
}
