//! Learning that a node did what can end a wait for a planned move.
//!
//! Layer: data plane.
//!
//! - **Owns.** This run's count of the holds of planned moves the node released and of the changes
//!   of its partition services, and the one question the node keeps open for each of these to each
//!   other node that something here waits for.
//! - **Depends on.** The interconnect's typed requests and retries.
//! - **Must not know.** What a hold keeps from working, how one is released, what a partition's
//!   service decides, or why anyone waits.
//!
//! Only the nodes that take part in a move hear that its hold ended. A move that is given up changes
//! no schedule either, so any other node that waits for a held unit has to ask the node that holds
//! it. A committed move does change the schedule, but the nodes install it one after another, and a
//! waiter's question can go through a node that is behind its own. Two counts tell it: a waiter
//! follows the node, asks again, finds that nothing has changed yet, and is woken once the count
//! does. A node that runs again holds nothing any more and counts from zero, so a count names its
//! run, and the counts of two runs always differ. However many waiters follow the same count of a
//! node, one request for it is outstanding. What this node does itself needs no request.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::{
    HandoffRelease, HandoffReleaseCount, HandoffReleasesRequest, RequestError,
};
use nervix_primitives::collections::dash_map::Entry;

use super::*;

/// What one node does that something here waits for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct FollowedRelease {
    pub(in crate::runtime) node: ClusterNodeName,
    pub(in crate::runtime) release: HandoffRelease,
}

/// What this node did that can end a wait for a planned move, and what something here waits for on
/// other nodes.
pub(in crate::runtime) struct HandoffReleases {
    /// How many holds of planned moves this run of the node has released.
    holds_ended: watch::Sender<u64>,
    /// How often this run of the node has changed its partition services.
    services_changed: watch::Sender<u64>,
    /// How often the followed node answered about each release that something here waits for, zero
    /// until its first answer. An entry lives as long as its follower, which leaves once nobody
    /// waits.
    followed: DashMap<FollowedRelease, watch::Sender<u64>, RandomState>,
}

impl Default for HandoffReleases {
    fn default() -> Self {
        Self {
            holds_ended: watch::channel(0).0,
            services_changed: watch::channel(0).0,
            followed: DashMap::default(),
        }
    }
}

impl HandoffReleases {
    /// This run's count of `release`.
    fn count_of(&self, release: HandoffRelease) -> &watch::Sender<u64> {
        match release {
            HandoffRelease::HoldEnded => &self.holds_ended,
            HandoffRelease::ServicesChanged => &self.services_changed,
        }
    }

    /// Counts `release` once more and wakes whoever waits for it. Whoever did it calls this once a
    /// waiter that looks again finds the change: the units a hold kept are free, or the service has
    /// taken its place.
    pub(in crate::runtime) fn announce(&self, release: HandoffRelease) {
        self.count_of(release).send_modify(|released| {
            *released = released
                .checked_add(1)
                .assured("one run of a node counts fewer than 2^64 releases");
        });
    }

    /// Changes from now on with every `release` of this node.
    pub(in crate::runtime) fn subscribe(&self, release: HandoffRelease) -> watch::Receiver<u64> {
        self.count_of(release).subscribe()
    }

    /// Whether anything waits for the next `release` of this node.
    #[cfg(test)]
    pub(in crate::runtime) fn is_awaited(&self, release: HandoffRelease) -> bool {
        self.count_of(release).receiver_count() > 0
    }

    /// The count of `release` in this node's run `run`, once it differs from `held`.
    async fn count_differing_from(
        &self,
        release: HandoffRelease,
        run: ClusterNodeIncarnation,
        held: Option<HandoffReleaseCount>,
    ) -> HandoffReleaseCount {
        let mut releases = self.subscribe(release);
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

    /// Follows what `followed` names. `ask` asks its node for that count, once it differs from the
    /// one named. The receiver comes with the node's first answer, and changes from then on with
    /// every such release of the node and whenever it runs again. Without an answer there is none,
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
        followed: &FollowedRelease,
        ask: impl Fn(Option<HandoffReleaseCount>) -> Asking + Send + 'static,
    ) -> Option<watch::Receiver<u64>>
    where
        Asking: Future<Output = error_stack::Result<HandoffReleaseCount, RequestError>>
            + Send
            + 'static,
    {
        let mut answers = match releases.followed.entry(followed.clone()) {
            Entry::Occupied(followed) => followed.get().subscribe(),
            Entry::Vacant(unfollowed) => {
                let (answers, waiter) = watch::channel(0);
                unfollowed.insert(answers.clone());
                let follower = ReleasesFollower {
                    releases: releases.clone(),
                    followed: followed.clone(),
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

/// Keeps one question about a node's releases of one kind open for as long as something here waits
/// for them.
struct ReleasesFollower {
    releases: Arc<HandoffReleases>,
    followed: FollowedRelease,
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
                        node = %self.followed.node,
                        release = ?self.followed.release,
                        error = %format_args!("{error:#}"),
                        "a node cannot be asked what it did that can end a wait for a planned move"
                    );
                    // The answers end with their follower, which ends every wait for them. Whoever
                    // waits then looks again instead of waiting for nothing.
                    self.releases.followed.remove(&self.followed);
                    return;
                }
                None => {
                    // A waiter joins under the entry, so the follower either leaves before one does
                    // or goes on for it with the count it holds.
                    let left = self
                        .releases
                        .followed
                        .remove_if(&self.followed, |_, answers| answers.receiver_count() == 0);
                    if left.is_some() {
                        return;
                    }
                }
            }
        }
    }
}

impl Runtime {
    /// Answers `request` in this node's run `run`, the one it is in, once its count differs from the
    /// one the asker holds.
    pub(crate) async fn answer_handoff_releases(
        &self,
        run: ClusterNodeIncarnation,
        request: HandoffReleasesRequest,
    ) -> HandoffReleaseCount {
        self.inner
            .handoff_releases
            .count_differing_from(request.release, run, request.held)
            .await
    }

    /// Follows what `followed` names. Once this resolves, the receiver changes with every such
    /// release of the node and whenever the node runs again. It resolves to none when the node
    /// cannot be asked, and the receiver closes once it no longer can.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter follows a node's releases once, when it meets a unit a move holds"
        )
    )]
    pub(in crate::runtime) async fn follow_handoff_releases(
        &self,
        followed: &FollowedRelease,
    ) -> Option<watch::Receiver<u64>> {
        let releases = &self.inner.handoff_releases;
        let dispatcher = match self.inner.remote_dispatcher.load_full() {
            Some(dispatcher) if *dispatcher.local_node_id() != followed.node => dispatcher,
            // The node itself, or one that joined no cluster and so knows no other.
            Some(_) | None => return Some(releases.subscribe(followed.release)),
        };
        let FollowedRelease { node, release } = followed.clone();
        HandoffReleases::follow(releases, followed, move |held| {
            let dispatcher = dispatcher.clone();
            let node = node.clone();
            async move {
                let request = HandoffReleasesRequest { release, held };
                dispatcher
                    .retry::<HandoffReleasesRequest>(&node)
                    .until_answered(|| dispatcher.request(&node, request))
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
