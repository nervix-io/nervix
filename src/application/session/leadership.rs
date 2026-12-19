//! Leadership as this node observes it, published once for all of its sessions.
//!
//! Layer: edges.
//!
//! - **Owns.** The one value of leadership this node observes, the owner that works it out again
//!   when consensus announces a leader's tenure or gossip announces a node's endpoints, and each
//!   session's subscription to that value.
//! - **Depends on.** The Raft topology watch for the leader, the gossip live-node watch and the
//!   endpoints discovery established for a node, and governed watch channels.
//! - **Must not know.** Frames, transports, consoles or what a session does with a change.
//!
//! The owner subscribes to both inputs before it reads either, reads the leader from the watch it
//! waits on, and publishes only a value that differs from the published one, so its own pass
//! converges. A session takes the first published value and then each later one that differs from
//! the one it took last; a session that has nothing to take waits and does nothing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::future::Future;

use nervix_client_wire::{Leadership, NodeEndpoints};
use nervix_consensus::{LeaderTenure, Observer, Proposer, RaftTopologyWatcher};
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, watch};
use tracing::debug;

use super::outcome::node_endpoints;
use crate::{
    application::command_result::NodeLocation,
    cluster::{ClusterHandle, LiveNodeWatcher},
};

/// Leadership as this node observes it: nothing until the owner's first pass, then the value its
/// latest pass worked out.
#[derive(Clone)]
pub(in crate::application) struct LeadershipPublication {
    sender: watch::Sender<Option<PublishedLeadership>>,
    refused_term: watch::Sender<Option<u64>>,
    write_ready: watch::Sender<()>,
}

/// The term distinguishes two elections that return the same leader and endpoints.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PublishedLeadership {
    term: Option<u64>,
    leadership: Leadership,
}

impl LeadershipPublication {
    pub(in crate::application) fn new() -> Self {
        Self {
            sender: watch::channel(None).0,
            refused_term: watch::channel(None).0,
            write_ready: watch::channel(()).0,
        }
    }

    /// Records that a reply can leave a client waiting for this leader's write lease. One wait
    /// serves all the refusals in the same term.
    pub(in crate::application) fn write_refused(&self, term: u64) {
        self.refused_term.send_if_modified(|pending| {
            if pending.is_some_and(|pending| pending >= term) {
                return false;
            }
            *pending = Some(term);
            true
        });
    }

    pub(super) fn follow_write_readiness(&self) -> watch::Receiver<()> {
        self.write_ready.subscribe()
    }

    /// Announces the local leader's next usable lease while clients have a reason to wait for it.
    /// A lost tenure ends the wait. The leadership publication independently reports its successor.
    async fn announce_write_readiness(&self, consensus: &Proposer) {
        let mut refusals = self.refused_term.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let term = *refusals.borrow_and_update();
            let Some(term) = term else {
                if refusals.changed().await.is_err() {
                    return;
                }
                continue;
            };
            let ready = nervix_primitives::select! {
                changed = refusals.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                ready = consensus.wait_for_write_after_refusal(term, None) => ready.is_ok(),
            };
            let cleared = self.refused_term.send_if_modified(|pending| {
                if *pending != Some(term) {
                    return false;
                }
                *pending = None;
                true
            });
            if ready && cleared {
                self.write_ready.send_replace(());
            }
        }
    }

    /// A session's subscription to this node's leadership.
    pub(super) fn follow(&self) -> LeadershipFollower {
        LeadershipFollower {
            published: self.sender.subscribe(),
            taken: None,
        }
    }

    /// Publishes `observed` unless it is the published value already, and says whether it did.
    fn publish(&self, observed: PublishedLeadership) -> bool {
        self.sender.send_if_modified(|published| {
            if published.as_ref() == Some(&observed) {
                return false;
            }
            *published = Some(observed);
            true
        })
    }
}

/// One session's subscription to the leadership its node publishes.
pub(super) struct LeadershipFollower {
    published: watch::Receiver<Option<PublishedLeadership>>,
    /// The value the session took last.
    taken: Option<PublishedLeadership>,
}

impl LeadershipFollower {
    /// What the session takes next: the first value its node published, then each later one that
    /// differs from the one it took last. Every call reads the published value afresh, so a call
    /// dropped while it waits loses nothing. `None` once the publication ended.
    pub(super) async fn next(&mut self) -> Option<Leadership> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let published = self.published.borrow_and_update().clone();
            if let Some(published) = published
                && self.taken.as_ref() != Some(&published)
            {
                let leadership = published.leadership.clone();
                self.taken = Some(published);
                return Some(leadership);
            }
            if self.published.changed().await.is_err() {
                return None;
            }
        }
    }
}

/// What leadership is observed from. Both inputs are subscribed to before the owner reads either.
trait LeadershipInputs {
    /// Waits until an input changed after it was last read. `false` once the leadership input
    /// ended, after which nothing on this node changes leadership.
    fn changed(&mut self) -> impl Future<Output = bool> + Send;

    /// The elected tenure from the topology that [`Self::changed`] waits on.
    fn tenure(&mut self) -> Option<LeaderTenure>;

    /// The endpoints discovery established for `node`, each absent until discovery has it.
    fn endpoints(&self, node: ClusterNodeName) -> impl Future<Output = NodeEndpoints> + Send;
}

/// Works out this node's leadership whenever an input changes, and publishes it for every session.
struct LeadershipOwner<I> {
    inputs: I,
    local: ClusterNodeName,
    publication: LeadershipPublication,
}

impl<I: LeadershipInputs> LeadershipOwner<I> {
    /// `inputs` are already subscribed, so a change after the owner's first read wakes it.
    fn new(inputs: I, local: ClusterNodeName, publication: LeadershipPublication) -> Self {
        Self {
            inputs,
            local,
            publication,
        }
    }

    /// Publishes leadership after each change of an input, one pass at a time; changes during a
    /// pass wake the next one. Ends once the leadership input ended.
    async fn run(mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = self.observe().await;
            let published = self.publication.publish(observed);
            debug!(
                published,
                "the leadership owner worked out this node's leadership"
            );
            if !self.inputs.changed().await {
                return;
            }
        }
    }

    async fn observe(&mut self) -> PublishedLeadership {
        let Some(tenure) = self.inputs.tenure() else {
            return PublishedLeadership {
                term: None,
                leadership: Leadership::Unknown,
            };
        };
        let leader = tenure.leader_id().clone();
        let leadership = if leader == self.local {
            Leadership::ServingNode(leader)
        } else {
            Leadership::Remote(self.inputs.endpoints(leader).await)
        };
        PublishedLeadership {
            term: Some(tenure.term()),
            leadership,
        }
    }
}

/// Leadership's inputs on a running node: the Raft leadership watch and the gossip live set.
struct NodeLeadershipInputs {
    topology: RaftTopologyWatcher,
    live_nodes: LiveNodeWatcher,
    /// Gossip stopped publishing the live set, so only the leadership input can change.
    gossip_ended: bool,
    /// Also held by the application, which starts and stops it.
    cluster: Arc<ClusterHandle>,
}

impl NodeLeadershipInputs {
    /// Subscribes to both inputs, so every change after this wakes the owner.
    async fn subscribe(consensus: &Observer, cluster: Arc<ClusterHandle>) -> Self {
        let topology = consensus.subscribe_topology();
        let live_nodes = cluster.watch_live_nodes().await;
        Self {
            topology,
            live_nodes,
            gossip_ended: false,
            cluster,
        }
    }
}

impl LeadershipInputs for NodeLeadershipInputs {
    async fn changed(&mut self) -> bool {
        loop {
            nervix_primitives::task::consume_budget().await;
            let gossip_open = !self.gossip_ended;
            nervix_primitives::select! {
                running = self.topology.changed() => return running,
                publishing = self.live_nodes.changed(), if gossip_open => {
                    if publishing {
                        return true;
                    }
                    self.gossip_ended = true;
                }
            }
        }
    }

    fn tenure(&mut self) -> Option<LeaderTenure> {
        self.topology.leader_tenure()
    }

    async fn endpoints(&self, node: ClusterNodeName) -> NodeEndpoints {
        node_endpoints(NodeLocation::discovered(&self.cluster, node).await)
    }
}

/// Publishes this node's leadership into `publication` until consensus stops.
pub(in crate::application) async fn observe_leadership(
    publication: LeadershipPublication,
    consensus: Proposer,
    cluster: Arc<ClusterHandle>,
) {
    let inputs = NodeLeadershipInputs::subscribe(&consensus.observer(), cluster).await;
    let local = consensus.local_node_id().clone();
    let leadership = LeadershipOwner::new(inputs, local, publication.clone());
    nervix_primitives::select! {
        () = leadership.run() => {}
        () = publication.announce_write_readiness(&consensus) => {}
    }
}

#[cfg(test)]
mod modeled_inputs;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
#[cfg(test)]
mod tests;
