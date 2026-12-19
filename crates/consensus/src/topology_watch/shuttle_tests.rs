//! A wait for a change of a node's Raft topology, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the wait, however a waiter, the publication of an election,
//!   another input of the waiter's and the end of the node's Raft interleave: a waiter that reads
//!   its leadership after each change it is told of never misses its own election, even when its
//!   other input wakes it between the two publications, and the wait ends with the node's Raft.
//! - **Depends on.** The production wait and its rule, and the model harness's Shuttle runner.
//! - **Must not know.** Raft or what a waiter decides once it leads.
//!
//! The model node publishes what the running node publishes, in the same order: its server metrics
//! first, then its complete metrics, which the waiter reads its leadership from. It has no clock. A
//! waiter that missed its election would stay blocked after the model's last publication, and
//! Shuttle reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task,
};

use super::{TopologyObservations, topology_changed};
use crate::{ClusterNodeName, LeaderTenure};

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the literal follows the node-name grammar")
}

/// The leadership the predecessor held when the waiter began.
fn predecessor() -> LeaderTenure {
    LeaderTenure {
        leader_id: node("node-1"),
        term: 1,
    }
}

/// The leadership the waiter's node wins.
fn own_tenure() -> LeaderTenure {
    LeaderTenure {
        leader_id: node("node-2"),
        term: 2,
    }
}

/// The leader one of a node's metrics names, or none while no leader is known.
type Leader = Option<LeaderTenure>;

/// What the running node publishes about its leadership, until its Raft stops, and another input
/// of the waiter's, such as the record it also waits on.
struct Node {
    server: Mutex<Option<watch::Sender<Leader>>>,
    complete: Mutex<Option<watch::Sender<Leader>>>,
    other: watch::Sender<u64>,
}

impl Node {
    /// A node whose metrics both name `leader`.
    fn knowing(leader: Leader) -> Arc<Self> {
        Arc::new(Self {
            server: Mutex::new(Some(watch::channel(leader.clone()).0)),
            complete: Mutex::new(Some(watch::channel(leader).0)),
            other: watch::channel(0).0,
        })
    }

    /// Publishes `leader` as Raft publishes one change, with the waiter's other input changing
    /// between its server metrics and its complete metrics.
    fn publish_around_another_change(&self, leader: Leader) {
        if let Some(server) = self.server.lock().as_ref() {
            server.send_replace(leader.clone());
        }
        self.other.send_modify(|changes| {
            *changes = changes
                .checked_add(1)
                .assured("the model changes the other input once")
        });
        if let Some(complete) = self.complete.lock().as_ref() {
            complete.send_replace(leader);
        }
    }

    /// Publishes `leader` as Raft publishes one change: its server metrics first, then its complete
    /// metrics.
    fn publish(&self, leader: Leader) {
        if let Some(server) = self.server.lock().as_ref() {
            server.send_replace(leader.clone());
        }
        if let Some(complete) = self.complete.lock().as_ref() {
            complete.send_replace(leader);
        }
    }

    /// Publishes `leader` in the server metrics alone, as a Raft that stops before it publishes
    /// the complete metrics of the change.
    fn publish_server(&self, leader: Leader) {
        if let Some(server) = self.server.lock().as_ref() {
            server.send_replace(leader);
        }
    }

    /// The node's Raft stops, and what published its metrics with it.
    fn stop(&self) {
        let server = self.server.lock().take();
        let complete = self.complete.lock().take();
        drop(server);
        drop(complete);
    }

    /// What a waiter observes of the node, subscribed before it reads anything.
    fn observe(&self) -> Observations {
        let server = match self.server.lock().as_ref() {
            Some(server) => server.subscribe(),
            // A node whose Raft stopped publishes nothing any more.
            None => watch::channel(None).1,
        };
        let complete = match self.complete.lock().as_ref() {
            Some(complete) => complete.subscribe(),
            None => watch::channel(None).1,
        };
        Observations { server, complete }
    }

    /// The waiter's other input, subscribed before it reads anything.
    fn observe_other(&self) -> watch::Receiver<u64> {
        self.other.subscribe()
    }
}

struct Observations {
    server: watch::Receiver<Leader>,
    complete: watch::Receiver<Leader>,
}

impl Observations {
    /// The leadership a waiter reads, from the complete metrics, as every reading of a node's
    /// leadership does.
    fn leader(&self) -> Leader {
        self.complete.borrow().clone()
    }
}

impl TopologyObservations for Observations {
    async fn server_changed(&mut self) -> bool {
        self.server.changed().await.is_ok()
    }

    async fn complete_changed(&mut self) -> bool {
        self.complete.changed().await.is_ok()
    }

    fn complete_shows_server(&self) -> bool {
        let complete = self.complete.borrow().clone();
        complete == *self.server.borrow()
    }

    fn see_complete_show_server(&mut self) -> bool {
        let complete = self.complete.borrow_and_update().clone();
        complete == *self.server.borrow_and_update()
    }
}

/// Waits, as a node that acts once it leads does, until the leadership it reads after each change
/// it is told of is its own. Answers whether it read that, or the wait ended with the node's Raft.
async fn wait_to_lead(mut observations: Observations) -> bool {
    let mut unreported = false;
    loop {
        task::consume_budget().await;
        if observations.leader() == Some(own_tenure()) {
            return true;
        }
        if !topology_changed(&mut unreported, &mut observations).await {
            return false;
        }
    }
}

/// Waits as [`wait_to_lead`] does, and reads its leadership again whenever its other input changes
/// as well, which drops the topology wait it was in.
async fn wait_to_lead_beside_another_input(
    mut observations: Observations,
    mut other: watch::Receiver<u64>,
) -> bool {
    let mut unreported = false;
    loop {
        task::consume_budget().await;
        // Marked seen before the leadership is read, so a change after the read wakes the wait.
        drop(other.borrow_and_update());
        if observations.leader() == Some(own_tenure()) {
            return true;
        }
        nervix_primitives::select! {
            changed = topology_changed(&mut unreported, &mut observations) => {
                if !changed {
                    return false;
                }
            }
            changed = other.changed() => {
                if changed.is_err() {
                    return false;
                }
            }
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
fn shuttle_a_waiter_never_misses_its_own_election() {
    explore(|| async {
        let node = Node::knowing(Some(predecessor()));
        let waiting = task::spawn(wait_to_lead(node.observe()));
        let electing = {
            let node = node.clone();
            task::spawn(async move {
                // A candidate knows no leader, then wins its election.
                node.publish(None);
                node.publish(Some(own_tenure()));
            })
        };
        let led = waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(
            led,
            "a waiter told of its election reads it before the node's Raft stops"
        );
        electing.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_waiter_that_another_input_wakes_first_never_misses_its_own_election() {
    explore(|| async {
        let node = Node::knowing(Some(predecessor()));
        let waiting = task::spawn(wait_to_lead_beside_another_input(
            node.observe(),
            node.observe_other(),
        ));
        let electing = {
            let node = node.clone();
            task::spawn(async move {
                node.publish(None);
                node.publish_around_another_change(Some(own_tenure()));
            })
        };
        let led = waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(
            led,
            "a waiter whose other input woke it during its election reads the election"
        );
        electing.await.assured(MODEL_TASKS_JOIN);
    });
}

#[test]
fn shuttle_a_topology_wait_ends_with_the_nodes_raft() {
    explore(|| async {
        let node = Node::knowing(Some(predecessor()));
        let waiting = task::spawn(wait_to_lead(node.observe()));
        let stopping = {
            let node = node.clone();
            task::spawn(async move {
                // Raft stops between the two publications of a change.
                node.publish_server(Some(own_tenure()));
                node.stop();
            })
        };
        let led = waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(
            !led,
            "a waiter reads no leadership the complete metrics never showed"
        );
        stopping.await.assured(MODEL_TASKS_JOIN);
    });
}
