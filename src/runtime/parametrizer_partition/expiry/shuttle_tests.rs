//! The owner's expiry scan racing the messages of a branch on two nodes.
//!
//! The model runs the production decisions, tables and counts of both nodes. A direct call stands
//! for the interconnect request that carries a question, a decision or a report between them.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    task::{AbortOnDropHandle, spawn, yield_now},
    unmodeled::sync::atomic::{AtomicUsize, Ordering},
};

use super::{
    super::tests::{clock_at, subject, tenant},
    *,
};

const TTL: std::time::Duration = std::time::Duration::from_secs(5);
const JOINS: &str = "Shuttle fails the execution when a model task panics, so every join succeeds";

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

/// A partition owned by one node and followed by another, with one branch that took its last input
/// at second 1. Every clock reads second 10, so a message that is finished now restarts the `TTL`.
#[derive(Clone)]
struct TwoNodes {
    owner: Arc<ParametrizerPartitionService>,
    follower: Arc<ParametrizerPartitionService>,
    branch: NamedBranch,
    /// What this model's messages have in motion, counted beside the production counts.
    in_motion: Arc<AtomicUsize>,
}

/// One message of the model, in motion until it is dropped.
struct Message {
    hold: BranchHold,
    in_motion: Arc<AtomicUsize>,
}

impl Message {
    fn finish(self) {
        self.in_motion.fetch_sub(1, Ordering::SeqCst);
        drop(self.hold);
    }
}

impl TwoNodes {
    fn new() -> Self {
        let node = |name: &str| ClusterNodeName::parse(name).assured("a valid fixture node");
        let mut partition = ParametrizerPartition::new(
            subject(),
            NonZeroUsize::new(4).assured("a positive limit"),
            TTL,
            vec![node("node-2")],
            BranchRegistry::new(),
            nervix_models::CheckpointLineage::new(1).into(),
        );
        let key = tenant("acme");
        let incarnation = partition.place(key.clone(), second(1)).incarnation;
        let table = OwnersTable {
            owner: node("node-1"),
            table: partition.table.clone(),
        };
        let service = |owner| {
            ParametrizerPartitionService::new(
                subject(),
                owner,
                node("node-1"),
                RelayPartitioning::Whole,
                1,
                clock_at(second(10)),
                ServiceOrigin::default(),
            )
        };
        let follower = service(None);
        follower.replace_view(table, &FormerViews::default());
        Self {
            owner: service(Some(partition)),
            follower,
            branch: NamedBranch { key, incarnation },
            in_motion: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn work(&self, node: &ParametrizerPartitionService) -> BranchWork {
        node.view
            .load()
            .work(&self.branch.key, self.branch.incarnation)
            .assured("the node follows the branch until it is removed")
            .clone()
    }

    /// Start something new on `node`. `None` when the branch takes nothing new there.
    fn start(&self, work: &BranchWork, origin: WorkOrigin) -> Option<Message> {
        let hold = work.start(origin)?;
        self.in_motion.fetch_add(1, Ordering::SeqCst);
        Some(Message {
            hold,
            in_motion: self.in_motion.clone(),
        })
    }

    /// Ask both nodes about the branch, the follower first or last.
    async fn ask(&self, follower_first: bool) -> AskedBranch {
        let branches = [self.branch.clone()];
        let ask = |node: &ParametrizerPartitionService| {
            node.work_in_motion(&branches, &FormerViews::default())
                .assured("both nodes follow the owner's table")
        };
        let answers = if follower_first {
            let follower = ask(&self.follower);
            yield_now().await;
            [ask(&self.owner), follower].concat()
        } else {
            let owner = ask(&self.owner);
            yield_now().await;
            [owner, ask(&self.follower)].concat()
        };
        AskedBranch {
            branch: self.branch.clone(),
            answers,
        }
    }

    fn follow(&self, publication: &BranchTablePublication) {
        for node in [&self.owner, &self.follower] {
            assert!(node.publish(publication, &FormerViews::default()));
        }
    }

    /// One look of the owner at the branch, as [`Runtime::expire_branches`] takes it. Returns
    /// whether it removed the branch.
    async fn look(&self, follower_first: bool) -> bool {
        let now = second(10);
        let mut asked = self.ask(follower_first).await;
        {
            let mut guard = self.owner.owner.lock().await;
            let owner = guard.as_mut().assured("the first node owns the partition");
            if !owner.holds(&self.branch, BranchTableStanding::Draining) {
                let (mut draining, drain) = owner.drain_idle_branches(now, vec![asked]);
                let Some(drain) = drain else {
                    return false;
                };
                self.follow(&drain);
                asked = draining.pop().assured("the branch drains");
            }
        }
        let again = self.ask(!follower_first).await;
        let mut guard = self.owner.owner.lock().await;
        let owner = guard.as_mut().assured("the first node owns the partition");
        let settled = owner.settle_draining_branches([(asked, again)]);
        assert!(!settled.unheard, "both nodes heard every decision");
        self.owner.note_finished_branches(&settled.moving);
        let Some(removal) = settled.removal else {
            return false;
        };
        assert_eq!(
            self.in_motion.load(Ordering::SeqCst),
            0,
            "the owner removes a branch only when nothing of it is in motion"
        );
        self.follow(&removal);
        true
    }

    /// Look at the draining branch each time a node says that it is done with it, until it is
    /// removed. A lost report leaves the model with no runnable task, which Shuttle reports.
    async fn remove_when_drained(&self) {
        let (follower, owner) = (self.follower.clone(), self.owner.clone());
        let _reports = AbortOnDropHandle::new(spawn(async move {
            loop {
                follower.finished.notified().await;
                owner.note_finished_branches(&follower.take_finished_branches());
            }
        }));
        loop {
            self.owner.finished.notified().await;
            let finished = self.owner.take_finished_branches();
            if finished.contains(&self.branch) && self.look(true).await {
                return;
            }
        }
    }
}

/// Invariant: a branch is removed only if no message was accepted into it, however the scan races
/// a message that enters it on one node and moves on to the other.
#[test]
fn shuttle_an_expiry_scan_racing_a_new_message_never_removes_a_branch_that_took_it() {
    for follower_first in [true, false] {
        explore(move || {
            shuttle::future::block_on(async move {
                let nodes = TwoNodes::new();
                let entry = nodes.clone();
                let input = spawn(async move {
                    let work = entry.work(&entry.follower);
                    let next_node = entry.work(&entry.owner);
                    let Some(message) = entry.start(&work, WorkOrigin::Accepted) else {
                        return false;
                    };
                    yield_now().await;
                    let moved = Message {
                        hold: next_node.carry_on(message.hold.origin()),
                        in_motion: message.in_motion,
                    };
                    drop(message.hold);
                    yield_now().await;
                    moved.finish();
                    true
                });
                let removed = nodes.look(follower_first).await;
                let accepted = input.await.assured(JOINS);
                assert_ne!(
                    removed, accepted,
                    "the branch is removed exactly when it took nothing new"
                );
            });
        });
    }
}

/// Invariant: a branch that waits for an answer is not removed, however late the answer comes, and
/// its `TTL` counts from the answer.
#[test]
fn shuttle_an_expiry_scan_racing_a_late_answer_counts_the_ttl_from_the_answer() {
    for follower_first in [true, false] {
        explore(move || {
            shuttle::future::block_on(async move {
                let nodes = TwoNodes::new();
                let work = nodes.work(&nodes.follower);
                let waiting = nodes
                    .start(&work, WorkOrigin::Accepted)
                    .assured("the branch lives");
                let answer = spawn(async move {
                    yield_now().await;
                    waiting.finish();
                });
                assert!(!nodes.look(follower_first).await);
                answer.await.assured(JOINS);
                let guard = nodes.owner.owner.lock().await;
                let owner = guard.as_ref().assured("the first node owns the partition");
                assert_eq!(
                    owner.registry.idle_since(&nodes.branch.key),
                    Some(second(10))
                );
            });
        });
    }
}

/// Invariant: a branch's own output keeps it from being removed until the output is delivered, and
/// from draining never. Once the branch drains, its generator starts nothing more.
#[test]
fn shuttle_a_draining_branch_delivers_the_output_it_made_and_makes_no_more() {
    for follower_first in [true, false] {
        explore(move || {
            shuttle::future::block_on(async move {
                let nodes = TwoNodes::new();
                let work = nodes.work(&nodes.follower);
                let held = nodes
                    .start(&work, WorkOrigin::Generated)
                    .assured("the branch lives");
                let generator = nodes.clone();
                let generating = spawn(async move {
                    for _ in 0..3 {
                        let Some(output) = generator.start(&work, WorkOrigin::Generated) else {
                            break;
                        };
                        yield_now().await;
                        output.finish();
                    }
                    work
                });
                let emitter = spawn(async move {
                    yield_now().await;
                    held.finish();
                });
                if !nodes.look(follower_first).await {
                    nodes.remove_when_drained().await;
                }
                let work = generating.await.assured(JOINS);
                emitter.await.assured(JOINS);
                assert!(work.is_removed());
                assert!(work.start(WorkOrigin::Generated).is_none());
            });
        });
    }
}
