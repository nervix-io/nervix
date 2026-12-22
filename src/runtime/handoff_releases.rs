//! Learning that a node released the hold of a planned move.
//!
//! Layer: data plane.
//!
//! - **Owns.** This node's count of the holds of planned moves it released, and the one question it
//!   keeps open to each node whose releases something here waits for.
//! - **Depends on.** The interconnect's typed requests and retries.
//! - **Must not know.** What a hold keeps from working, how one is released, or why anyone waits.
//!
//! Only the nodes that take part in a move hear that its hold ended. A move that is given up changes
//! no schedule either, so any other node that waits for a held unit has to ask the node that holds
//! it. The count tells it: a waiter follows the node, finds the unit still held, and is woken once
//! the count changes. However many waiters follow one node, one request is outstanding to it. This
//! node's own waiters follow it in the same way, without the request.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::{HandoffReleasesRequest, RequestError};
use nervix_primitives::collections::dash_map::Entry;

use super::*;

/// The holds of planned moves this node released, and what it learned about those of other nodes.
pub(in crate::runtime) struct HandoffReleases {
    /// How many holds this node has released since it started.
    released: watch::Sender<u64>,
    /// The count of each node whose releases something here waits for, absent until that node
    /// answered. An entry lives as long as its follower, which leaves once nobody waits.
    followed: DashMap<ClusterNodeName, watch::Sender<Option<u64>>, RandomState>,
}

impl Default for HandoffReleases {
    fn default() -> Self {
        Self {
            released: watch::channel(0).0,
            followed: DashMap::default(),
        }
    }
}

impl HandoffReleases {
    /// Counts one more released hold and wakes whoever waits for it. The release calls this once the
    /// units it held are free, so a waiter that looks again finds them so.
    pub(in crate::runtime) fn announce(&self) {
        self.released.send_modify(|released| {
            *released = released
                .checked_add(1)
                .assured("a node releases fewer than 2^64 holds");
        });
    }

    /// How many holds this node has released, once that differs from `held`.
    async fn count_differing_from(&self, held: Option<u64>) -> u64 {
        let mut released = self.released.subscribe();
        *released
            .wait_for(|released| Some(*released) != held)
            .await
            .assured("the count lives as long as this borrow of it")
    }
}

/// Keeps one question about the holds of a node open for as long as something here waits for them.
struct ReleasesFollower {
    releases: Arc<HandoffReleases>,
    node: ClusterNodeName,
    /// What carries the question to the node. Absent when the node is this one, which asks itself.
    dispatcher: Option<StdArc<RemoteDispatcher>>,
    /// The count the node answered last, shared with whoever waits.
    learned: watch::Sender<Option<u64>>,
}

impl ReleasesFollower {
    async fn run(self) {
        let mut held = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = nervix_primitives::select! {
                biased;
                () = self.learned.closed() => None,
                answer = self.ask(held) => Some(answer),
            };
            match answer {
                Some(Ok(released)) => {
                    held = Some(released);
                    self.learned.send_replace(held);
                }
                Some(Err(error)) => {
                    tracing::debug!(
                        node = %self.node,
                        error = %format_args!("{error:#}"),
                        "a node cannot be asked which holds of planned moves it released"
                    );
                    // The count ends with its follower, which ends every wait for it. Whoever waits
                    // then looks again instead of waiting for nothing.
                    self.releases.followed.remove(&self.node);
                    return;
                }
                None => {
                    // A waiter joins under the entry, so the follower either leaves before one does
                    // or goes on for it with the count it holds.
                    let left = self
                        .releases
                        .followed
                        .remove_if(&self.node, |_, learned| learned.receiver_count() == 0);
                    if left.is_some() {
                        return;
                    }
                }
            }
        }
    }

    /// Asks the node for its count, once that differs from `held`.
    async fn ask(&self, held: Option<u64>) -> error_stack::Result<u64, RequestError> {
        let Some(dispatcher) = self.dispatcher.as_ref() else {
            return Ok(self.releases.count_differing_from(held).await);
        };
        let answer = dispatcher
            .retry::<HandoffReleasesRequest>(&self.node)
            .until_answered(|| dispatcher.request(&self.node, HandoffReleasesRequest { held }))
            .await?;
        Ok(answer.released)
    }
}

impl Runtime {
    /// Answers how many holds of planned moves this node has released, once that differs from
    /// `held`.
    pub(crate) async fn handoff_releases_differing_from(&self, held: Option<u64>) -> u64 {
        self.inner.handoff_releases.count_differing_from(held).await
    }

    /// Follows the holds of planned moves that `node` releases. The receiver holds the count `node`
    /// answered last, absent until its first answer. From a count on, every further release changes
    /// it. The receiver closes when `node` can no longer be asked.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter follows a node's releases once, when it meets a unit a move holds"
        )
    )]
    pub(in crate::runtime) fn follow_handoff_releases(
        &self,
        node: &ClusterNodeName,
    ) -> watch::Receiver<Option<u64>> {
        let releases = &self.inner.handoff_releases;
        match releases.followed.entry(node.clone()) {
            Entry::Occupied(followed) => followed.get().subscribe(),
            Entry::Vacant(unfollowed) => {
                let (learned, waiter) = watch::channel(None);
                unfollowed.insert(learned.clone());
                let dispatcher = match self.inner.remote_dispatcher.load_full() {
                    Some(dispatcher) if dispatcher.local_node_id() != node => Some(dispatcher),
                    Some(_) | None => None,
                };
                let follower = ReleasesFollower {
                    releases: releases.clone(),
                    node: node.clone(),
                    dispatcher,
                    learned,
                };
                nervix_primitives::task::spawn(follower.run());
                waiter
            }
        }
    }
}

#[cfg(test)]
#[path = "handoff_releases_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "handoff_releases_shuttle_tests.rs"]
mod shuttle_tests;
