//! The owner's expiry scan racing the messages of a branch on two nodes.
//!
//! The owner tells its decisions to one kind of second node, which runs parts of its branches. The
//! other kind only takes input, and the owner merely asks it.
//!
//! The model runs the production decisions, tables and counts of both nodes. A direct call stands
//! for the interconnect request that carries a question, a decision or a report between them.

use std::future::Future;

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    task::{AbortOnDropHandle, spawn, yield_now},
    unmodeled::sync::atomic::{AtomicUsize, Ordering},
};

use super::{
    super::tests::{clock_at, ordered, subject, tenant},
    *,
};

const TTL: std::time::Duration = std::time::Duration::from_secs(5);
const JOINS: &str = "Shuttle fails the execution when a model task panics, so every join succeeds";

/// What the second node does for the partition.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SecondNode {
    /// It runs parts of the branches, so the owner tells it every decision.
    Follower,
    /// It only takes input. It read the owner's table by itself, and the owner merely asks it.
    Listener,
}

/// Explore `check` with a second node of each of `kinds`, which the owner asks first or last.
fn explore<Checked>(
    kinds: &[SecondNode],
    check: impl Fn(TwoNodes, bool) -> Checked + Send + Sync + Copy + 'static,
) where
    Checked: Future<Output = ()>,
{
    for &kind in kinds {
        for second_first in [true, false] {
            let run = move || shuttle::future::block_on(check(TwoNodes::with(kind), second_first));
            check_random(run, 1_000);
            check_pct(run, 1_000, 3);
        }
    }
}

fn second(second: i64) -> Timestamp {
    Timestamp::from_unix_nanos(second * 1_000_000_000)
}

/// A partition owned by one node, and a second node with one branch of it, which took its last
/// input at second 1. Every clock reads second 10, so a message that is finished now restarts the
/// `TTL`.
#[derive(Clone)]
struct TwoNodes {
    owner: Arc<ParametrizerPartitionService>,
    second: Arc<ParametrizerPartitionService>,
    kind: SecondNode,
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
    fn with(kind: SecondNode) -> Self {
        let node = |name: &str| ClusterNodeName::parse(name).assured("a valid fixture node");
        let followers = match kind {
            SecondNode::Follower => vec![node("node-2")],
            SecondNode::Listener => Vec::new(),
        };
        let mut partition = ParametrizerPartition::new(
            subject(),
            Some(NonZeroUsize::new(4).assured("a positive limit")),
            TTL,
            followers,
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
        );
        let key = tenant("acme");
        let incarnation = partition.place(ordered(&key), second(1)).incarnation;
        let table = OwnersTable {
            owner: node("node-1"),
            start: partition.start,
            table: partition.table.clone(),
        };
        let service = |owner| {
            ParametrizerPartitionService::new(
                subject(),
                owner,
                node("node-1"),
                tenant_order(),
                1,
                clock_at(second(10)),
                ServiceOrigin::default(),
            )
        };
        let second = service(None);
        second.replace_view(table, &FormerViews::default());
        Self {
            owner: service(Some(partition)),
            second,
            kind,
            branch: NamedBranch { key, incarnation },
            in_motion: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn work(&self, node: &ParametrizerPartitionService) -> BranchWork {
        node.view
            .load()
            .work(&self.branch.key, self.branch.incarnation)
            .assured("the node knows the branch until it is removed")
            .clone()
    }

    /// Start something new on a node. `None` when the branch takes nothing new there.
    fn start(&self, work: &BranchWork, origin: WorkOrigin) -> Option<Message> {
        let hold = work.start(origin)?;
        self.in_motion.fetch_add(1, Ordering::SeqCst);
        Some(Message {
            hold,
            in_motion: self.in_motion.clone(),
        })
    }

    /// Ask both nodes about the branch, which the owner has as `standing`, the second one first or
    /// last.
    async fn ask(&self, second_first: bool, standing: AskedStanding) -> AskedBranch {
        let to_second = match self.kind {
            SecondNode::Follower => AskedStanding::Followed,
            SecondNode::Listener => standing,
        };
        let branches = [self.branch.clone()];
        let ask = |node: &ParametrizerPartitionService, standing| {
            node.work_as_asked(standing, &branches, &FormerViews::default())
                .assured("each of the two nodes can answer")
        };
        let answers = if second_first {
            let second = ask(&self.second, to_second);
            yield_now().await;
            [ask(&self.owner, AskedStanding::Followed), second].concat()
        } else {
            let owner = ask(&self.owner, AskedStanding::Followed);
            yield_now().await;
            [owner, ask(&self.second, to_second)].concat()
        };
        AskedBranch {
            branch: self.branch.clone(),
            answers,
        }
    }

    /// Bring a decision of the owner to every node that has its table.
    fn tell(&self, publication: &BranchTablePublication) {
        assert!(self.owner.publish(publication, &FormerViews::default()));
        if self.kind == SecondNode::Follower {
            assert!(self.second.publish(publication, &FormerViews::default()));
        }
    }

    /// Whether the owner has the branch as draining.
    async fn is_draining(&self) -> bool {
        let guard = self.owner.owner.lock().await;
        let owner = guard.as_ref().assured("the first node owns the partition");
        owner.holds(&self.branch, BranchTableStanding::Draining)
    }

    /// One look of the owner at the branch, as [`Runtime::expire_branches`] takes it. Returns
    /// whether it removed the branch.
    async fn look(&self, second_first: bool) -> bool {
        let before = if self.is_draining().await {
            self.ask(second_first, AskedStanding::Draining).await
        } else {
            let quiet = self.ask(second_first, AskedStanding::Living).await;
            let mut guard = self.owner.owner.lock().await;
            let owner = guard.as_mut().assured("the first node owns the partition");
            let (mut draining, drain) = owner.drain_idle_branches(second(10), vec![quiet]);
            let Some(drain) = drain else {
                return false;
            };
            self.tell(&drain);
            draining.pop().assured("the branch drains")
        };
        let again = self.ask(!second_first, AskedStanding::Draining).await;
        let mut guard = self.owner.owner.lock().await;
        let owner = guard.as_mut().assured("the first node owns the partition");
        let settled = owner.settle_draining_branches([(before, again)]);
        assert!(!settled.unheard, "both nodes heard that the branch drains");
        self.owner.note_finished_branches(&settled.moving);
        let Some(removal) = settled.removal else {
            return false;
        };
        assert_eq!(
            self.in_motion.load(Ordering::SeqCst),
            0,
            "the owner removes a branch only when nothing of it is in motion"
        );
        self.tell(&removal);
        true
    }

    /// Look at the draining branch each time a node says that it is done with it, until it is
    /// removed. A lost report leaves the model with no runnable task, which Shuttle reports.
    async fn remove_when_drained(&self) {
        let (second, owner) = (self.second.clone(), self.owner.clone());
        let _reports = AbortOnDropHandle::new(spawn(async move {
            loop {
                second.finished.notified().await;
                owner.note_finished_branches(&second.take_finished_branches());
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
/// a message that enters it on one node and moves on to the other. A branch that drains although it
/// took the message is removed once the message is through.
#[test]
fn shuttle_an_expiry_scan_racing_a_new_message_never_removes_a_branch_that_took_it() {
    let kinds = [SecondNode::Follower, SecondNode::Listener];
    explore(&kinds, |nodes, second_first| async move {
        let entry = nodes.clone();
        let (entered, next) = (nodes.work(&nodes.second), nodes.work(&nodes.owner));
        let input = spawn(async move {
            let Some(message) = entry.start(&entered, WorkOrigin::Accepted) else {
                return false;
            };
            yield_now().await;
            let moved = Message {
                hold: next.carry_on(message.hold.origin()),
                in_motion: message.in_motion,
            };
            drop(message.hold);
            yield_now().await;
            moved.finish();
            true
        });
        let removed = nodes.look(second_first).await;
        let accepted = input.await.assured(JOINS);
        assert_ne!(
            removed, accepted,
            "the branch is removed exactly when it took nothing new"
        );
        if nodes.is_draining().await {
            nodes.remove_when_drained().await;
        }
    });
}

/// Invariant: a branch that waits for an answer is not removed, however late the answer comes, and
/// its `TTL` counts from the answer.
#[test]
fn shuttle_an_expiry_scan_racing_a_late_answer_counts_the_ttl_from_the_answer() {
    let kinds = [SecondNode::Follower, SecondNode::Listener];
    explore(&kinds, |nodes, second_first| async move {
        let work = nodes.work(&nodes.second);
        let waiting = nodes
            .start(&work, WorkOrigin::Accepted)
            .assured("the branch lives");
        let answer = spawn(async move {
            yield_now().await;
            waiting.finish();
        });
        assert!(!nodes.look(second_first).await);
        answer.await.assured(JOINS);
        let guard = nodes.owner.owner.lock().await;
        let owner = guard.as_ref().assured("the first node owns the partition");
        assert_eq!(
            owner.registry.idle_since(&nodes.branch.key),
            Some(second(10))
        );
    });
}

/// Invariant: a branch's own output keeps it from being removed until the output is delivered, and
/// from draining never. Once the branch drains, its generator starts nothing more. A node that only
/// takes input runs no generator.
#[test]
fn shuttle_a_draining_branch_delivers_the_output_it_made_and_makes_no_more() {
    explore(&[SecondNode::Follower], |nodes, second_first| async move {
        let work = nodes.work(&nodes.second);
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
        if !nodes.look(second_first).await {
            nodes.remove_when_drained().await;
        }
        let work = generating.await.assured(JOINS);
        emitter.await.assured(JOINS);
        assert!(work.is_removed());
        assert!(work.start(WorkOrigin::Generated).is_none());
    });
}
