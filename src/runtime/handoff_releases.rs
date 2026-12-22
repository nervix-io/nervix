//! Learning that a node released the hold of a planned move.
//!
//! Layer: data plane.
//!
//! - **Owns.** The count of the holds of planned moves this run of the node released, and the one
//!   question the node keeps open to each other node whose releases something here waits for.
//! - **Depends on.** The interconnect's typed requests and retries.
//! - **Must not know.** What a hold keeps from working, how one is released, or why anyone waits.
//!
//! Only the nodes that take part in a move hear that its hold ended. A move that is given up changes
//! no schedule either, so any other node that waits for a held unit has to ask the node that holds
//! it. The count tells it: a waiter follows the node, finds the unit still held, and is woken once
//! the count changes. A node that runs again holds nothing any more and counts from zero, so a count
//! names its run, and the counts of two runs always differ. However many waiters follow one node, one
//! request is outstanding to it. What this node releases itself needs no request.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::{HandoffReleaseCount, HandoffReleasesRequest, RequestError};
use nervix_primitives::collections::dash_map::Entry;

use super::*;

/// The holds of planned moves this node released, and the other nodes whose releases something here
/// waits for.
pub(in crate::runtime) struct HandoffReleases {
    /// How many holds this run of the node has released.
    released: watch::Sender<u64>,
    /// How often each node answered whose releases something here waits for, zero until its first
    /// answer. An entry lives as long as its follower, which leaves once nobody waits.
    followed: DashMap<ClusterNodeName, watch::Sender<u64>, RandomState>,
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

    /// The count of this node's run `run`, once it differs from `held`.
    async fn count_differing_from(
        &self,
        run: ClusterNodeIncarnation,
        held: Option<HandoffReleaseCount>,
    ) -> HandoffReleaseCount {
        let mut releases = self.released.subscribe();
        let released = *releases
            .wait_for(|released| {
                let counted = HandoffReleaseCount {
                    run,
                    released: *released,
                };
                Some(counted) != held
            })
            .await
            .assured("the count lives as long as this borrow of it");
        HandoffReleaseCount { run, released }
    }

    /// Follows the holds `node` releases. `ask` asks it for its count, once that differs from the
    /// one named. The receiver comes with the node's first answer, and changes from then on with
    /// every hold the node releases and whenever it runs again. Without an answer there is none,
    /// and it closes once the node can no longer be asked.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter joins a node's follower once, when it meets a unit a move holds"
        )
    )]
    async fn follow<Asking>(
        releases: &Arc<Self>,
        node: &ClusterNodeName,
        ask: impl Fn(Option<HandoffReleaseCount>) -> Asking + Send + 'static,
    ) -> Option<watch::Receiver<u64>>
    where
        Asking: Future<Output = error_stack::Result<HandoffReleaseCount, RequestError>>
            + Send
            + 'static,
    {
        let mut answers = match releases.followed.entry(node.clone()) {
            Entry::Occupied(followed) => followed.get().subscribe(),
            Entry::Vacant(unfollowed) => {
                let (answers, waiter) = watch::channel(0);
                unfollowed.insert(answers.clone());
                let follower = ReleasesFollower {
                    releases: releases.clone(),
                    node: node.clone(),
                    answers,
                };
                nervix_primitives::task::spawn(follower.run(ask));
                waiter
            }
        };
        if answers.wait_for(|answers| *answers > 0).await.is_err() {
            return None;
        }
        Some(answers)
    }
}

/// Keeps one question about the releases of a node open for as long as something here waits for them.
struct ReleasesFollower {
    releases: Arc<HandoffReleases>,
    node: ClusterNodeName,
    /// How often the node answered, shared with whoever waits.
    answers: watch::Sender<u64>,
}

impl ReleasesFollower {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a follower runs while something waits for a node's planned moves, and \
                      leaves the shared map once"
        )
    )]
    async fn run<Asking>(self, ask: impl Fn(Option<HandoffReleaseCount>) -> Asking)
    where
        Asking: Future<Output = error_stack::Result<HandoffReleaseCount, RequestError>>,
    {
        let mut held = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = nervix_primitives::select! {
                biased;
                () = self.answers.closed() => None,
                answer = ask(held) => Some(answer),
            };
            match answer {
                Some(Ok(count)) => {
                    held = Some(count);
                    self.answers.send_modify(|answers| {
                        *answers = answers
                            .checked_add(1)
                            .assured("a node answers fewer than 2^64 questions");
                    });
                }
                Some(Err(error)) => {
                    tracing::debug!(
                        node = %self.node,
                        error = %format_args!("{error:#}"),
                        "a node cannot be asked which holds of planned moves it released"
                    );
                    // The answers end with their follower, which ends every wait for them. Whoever
                    // waits then looks again instead of waiting for nothing.
                    self.releases.followed.remove(&self.node);
                    return;
                }
                None => {
                    // A waiter joins under the entry, so the follower either leaves before one does
                    // or goes on for it with the count it holds.
                    let left = self
                        .releases
                        .followed
                        .remove_if(&self.node, |_, answers| answers.receiver_count() == 0);
                    if left.is_some() {
                        return;
                    }
                }
            }
        }
    }
}

impl Runtime {
    /// Answers how many holds of planned moves this node released in its run `run`, the one it is
    /// in, once that differs from `held`.
    pub(crate) async fn handoff_releases_differing_from(
        &self,
        run: ClusterNodeIncarnation,
        held: Option<HandoffReleaseCount>,
    ) -> HandoffReleaseCount {
        self.inner
            .handoff_releases
            .count_differing_from(run, held)
            .await
    }

    /// Follows the holds of planned moves that `node` releases. Once this resolves, the receiver
    /// changes with every hold `node` releases and whenever it runs again. It resolves to none when
    /// `node` cannot be asked, and the receiver closes once it no longer can.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter follows a node's releases once, when it meets a unit a move holds"
        )
    )]
    pub(in crate::runtime) async fn follow_handoff_releases(
        &self,
        node: &ClusterNodeName,
    ) -> Option<watch::Receiver<u64>> {
        let releases = &self.inner.handoff_releases;
        let dispatcher = match self.inner.remote_dispatcher.load_full() {
            Some(dispatcher) if dispatcher.local_node_id() != node => dispatcher,
            // The node itself, or one that joined no cluster and so knows no other.
            Some(_) | None => return Some(releases.released.subscribe()),
        };
        let asked = node.clone();
        HandoffReleases::follow(releases, node, move |held| {
            let dispatcher = dispatcher.clone();
            let asked = asked.clone();
            async move {
                dispatcher
                    .retry::<HandoffReleasesRequest>(&asked)
                    .until_answered(|| dispatcher.request(&asked, HandoffReleasesRequest { held }))
                    .await
            }
        })
        .await
    }
}

#[cfg(test)]
#[path = "handoff_releases_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "handoff_releases_shuttle_tests.rs"]
mod shuttle_tests;
