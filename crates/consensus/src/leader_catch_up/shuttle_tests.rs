//! A leader's wait for its log to be applied, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the wait, however the node's application, its leadership and the
//!   end of its consensus interleave with it. It never misses the change it waits for, it reports a
//!   leader caught up only with a state that holds everything written before its tenure, and it
//!   ends with the tenure and with the node's consensus.
//! - **Depends on.** The production wait and its rule, and the model harness's Shuttle runner.
//! - **Must not know.** Raft, durable storage, or what a leader decides once it caught up.
//!
//! The model node publishes what the running node publishes, in the same order: the applied state
//! first, then the revision that announces it. It has no clock. A wait that missed a change would
//! stay blocked after the model's last one, and Shuttle reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task,
};
use openraft::{type_config::alias::LeaderIdOf, vote::RaftLeaderIdExt};

use super::{CatchUp, CatchUpObservations, OpenedLog, catch_up};
use crate::{ClusterNodeName, LeaderTenure, LeadershipObservation, LogIdOf, TypeConfig};

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The term the predecessor led, the term this node leads, and the term of its successor.
const PREDECESSOR_TERM: u64 = 1;
const OWN_TERM: u64 = 2;
const SUCCESSOR_TERM: u64 = 3;

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

/// The node whose wait is explored.
fn local() -> ClusterNodeName {
    node("node-2")
}

/// The node that replaces it as the leader.
fn successor() -> ClusterNodeName {
    node("node-3")
}

fn tenure(leader: &str, term: u64) -> LeaderTenure {
    LeaderTenure {
        leader_id: node(leader),
        term,
    }
}

fn own_tenure() -> LeaderTenure {
    tenure("node-2", OWN_TERM)
}

/// The position of the entry `leader` wrote in `term` at `index`.
fn position(leader: &str, term: u64, index: u64) -> LogIdOf {
    let leader = <LeaderIdOf<TypeConfig> as RaftLeaderIdExt>::new_committed(term, node(leader));
    LogIdOf::new(leader, index)
}

/// What the running node publishes.
struct Node {
    /// The newest applied entry, which stands for the state applied through it.
    applied: Mutex<LogIdOf>,
    /// What announces an applied state, until the node's consensus stops.
    revisions: Mutex<Option<watch::Sender<u64>>>,
    leadership: watch::Sender<Option<LeaderTenure>>,
}

impl Node {
    /// `node-2` while it leads its own tenure and has applied its log through `applied`.
    fn leading(applied: LogIdOf) -> Arc<Self> {
        Arc::new(Self {
            revisions: Mutex::new(Some(watch::channel(applied.index).0)),
            applied: Mutex::new(applied),
            leadership: watch::channel(Some(own_tenure())).0,
        })
    }

    fn apply(&self, entry: LogIdOf) {
        let revision = entry.index;
        *self.applied.lock() = entry;
        if let Some(revisions) = self.revisions.lock().as_ref() {
            revisions.send_replace(revision);
        }
    }

    fn replace_leader(&self, tenure: LeaderTenure) {
        self.leadership.send_replace(Some(tenure));
    }

    /// The node's consensus stops, and what announced its applied states with it.
    fn stop(&self) {
        let revisions = self.revisions.lock().take();
        drop(revisions);
    }

    fn applied(&self) -> LogIdOf {
        self.applied.lock().clone()
    }
}

/// How the wait of a node ended, and the newest entry the node had applied by then.
struct Ended {
    how: CatchUp,
    applied: LogIdOf,
}

/// The wait of `node`, after a log that ended with `opened` when its process opened it.
async fn caught_up(node: Arc<Node>, opened: Option<LogIdOf>) -> Ended {
    let revisions = match node.revisions.lock().as_ref() {
        Some(revisions) => revisions.subscribe(),
        // A node whose consensus stopped publishes nothing any more.
        None => watch::channel(0).1,
    };
    let mut observations = Observations {
        revisions,
        leadership: node.leadership.subscribe(),
        node: node.clone(),
    };
    let opened = OpenedLog { last: opened };
    let how = catch_up(&mut observations, &local(), &opened).await;
    Ended {
        how,
        applied: node.applied(),
    }
}

struct Observations {
    node: Arc<Node>,
    revisions: watch::Receiver<u64>,
    leadership: watch::Receiver<Option<LeaderTenure>>,
}

impl CatchUpObservations for Observations {
    fn applied(&self) -> Option<LogIdOf> {
        Some(self.node.applied())
    }

    fn leadership(&self) -> Option<LeaderTenure> {
        self.leadership.borrow().clone()
    }

    async fn changed(&mut self) -> bool {
        nervix_primitives::select! {
            changed = self.revisions.changed() => changed.is_ok(),
            changed = self.leadership.changed() => changed.is_ok(),
        }
    }
}

/// Explores `model` on the modeled runtime.
fn explore<Model>(model: impl Fn() -> Model + Send + Sync + 'static)
where
    Model: Future<Output = ()>,
{
    check_random_and_pct(move || {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(model());
    });
}

#[test]
fn shuttle_a_leader_never_misses_the_application_of_its_own_first_entry() {
    explore(|| async {
        let node = Node::leading(position("node-1", PREDECESSOR_TERM, 1));
        let found = position("node-1", PREDECESSOR_TERM, 2);
        let waiting = task::spawn(caught_up(node.clone(), Some(found.clone())));
        node.apply(found);
        let own_first = position("node-2", OWN_TERM, 3);
        node.apply(own_first.clone());
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(ended.how, CatchUp::CaughtUp(own_tenure()));
        assert_eq!(
            ended.applied, own_first,
            "the state holds what the predecessor wrote once the wait ends"
        );
    });
}

#[test]
fn shuttle_a_resumed_tenure_never_misses_the_application_of_the_end_of_its_log() {
    explore(|| async {
        // The tenure's own first entry is applied, and the process found two more it wrote before
        // it stopped.
        let node = Node::leading(position("node-2", OWN_TERM, 1));
        let found = position("node-2", OWN_TERM, 3);
        let waiting = task::spawn(caught_up(node.clone(), Some(found.clone())));
        node.apply(position("node-2", OWN_TERM, 2));
        node.apply(found.clone());
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(ended.how, CatchUp::CaughtUp(own_tenure()));
        assert_eq!(
            ended.applied, found,
            "the state holds what the tenure wrote before its process started once the wait ends"
        );
    });
}

#[test]
fn shuttle_a_wait_that_races_the_end_of_its_tenure_reports_no_state_that_misses_what_preceded_it() {
    explore(|| async {
        let predecessor = position("node-1", PREDECESSOR_TERM, 1);
        let own_first = position("node-2", OWN_TERM, 2);
        let node = Node::leading(predecessor.clone());
        let waiting = task::spawn(caught_up(node.clone(), Some(predecessor)));
        let replacing = {
            let node = node.clone();
            task::spawn(async move {
                node.replace_leader(tenure("node-3", SUCCESSOR_TERM));
            })
        };
        node.apply(own_first.clone());
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        match ended.how {
            CatchUp::CaughtUp(led) => {
                assert_eq!(led, own_tenure());
                assert_eq!(
                    ended.applied, own_first,
                    "a leader caught up only with its own first entry applied"
                );
            }
            CatchUp::NotLeading(observed) => assert_eq!(
                observed,
                LeadershipObservation::Leader(successor()),
                "a wait that ends with its tenure names the successor"
            ),
        }
        replacing.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_wait_ends_with_its_tenure() {
    explore(|| async {
        let predecessor = position("node-1", PREDECESSOR_TERM, 1);
        let node = Node::leading(predecessor.clone());
        let waiting = task::spawn(caught_up(node.clone(), Some(predecessor)));
        node.replace_leader(tenure("node-3", SUCCESSOR_TERM));
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(
            ended.how,
            CatchUp::NotLeading(LeadershipObservation::Leader(successor()))
        );
    });
}

#[test]
fn shuttle_a_wait_ends_with_the_nodes_consensus() {
    explore(|| async {
        let predecessor = position("node-1", PREDECESSOR_TERM, 1);
        let node = Node::leading(predecessor.clone());
        let waiting = task::spawn(caught_up(node.clone(), Some(predecessor)));
        node.stop();
        let ended = waiting.await.assured(MODEL_TASKS_JOIN);
        assert_eq!(
            ended.how,
            CatchUp::NotLeading(LeadershipObservation::NoLeader)
        );
    });
}
