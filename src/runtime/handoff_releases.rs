//! Learning that a node did what can end a wait for a planned move.
//!
//! Layer: data plane.
//!
//! - **Owns.** This run's count of the holds of planned moves the node released and of the changes
//!   of its partition services, the one question the node keeps open for each such count of another
//!   node that something waits for, and what it tells a node that asks it for its own count or for
//!   that of a node it follows.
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
//!
//! A waiter's question can go to a node that has to ask another one before it can decide. The waiter
//! then follows that other node through the one it asks, so it depends on no connection that its
//! question does not need. What travels is the count of the node that did it, never one of the node
//! between them. So the waiter also hears of a release that the node between them missed, because it
//! was not following just then or runs again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::{
    HandoffRelease, HandoffReleaseCount, HandoffReleasesAnswer, HandoffReleasesRequest,
    RequestError,
};
use nervix_primitives::collections::dash_map::Entry;

use super::*;

/// What one node does that something here waits for, and the node that is asked about it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct FollowedRelease {
    node: ClusterNodeName,
    release: HandoffRelease,
    /// `node` itself, or a node that reaches it and follows it for this one.
    asked: ClusterNodeName,
}

impl FollowedRelease {
    /// Each `release` of `node`, which is asked about it itself.
    pub(in crate::runtime) fn of(node: &ClusterNodeName, release: HandoffRelease) -> Self {
        Self {
            node: node.clone(),
            release,
            asked: node.clone(),
        }
    }

    /// The same release, but `asked` follows its node and is asked about it.
    pub(in crate::runtime) fn through(self, asked: &ClusterNodeName) -> Self {
        Self {
            asked: asked.clone(),
            ..self
        }
    }
}

/// One waiter's view of a release it follows.
pub(in crate::runtime) enum ReleaseWatch {
    /// What this node does itself: how often this run of it did.
    Own(watch::Receiver<u64>),
    /// What another node does: the count of it that was answered last, none before the first
    /// answer. It closes once the node can no longer be followed.
    Followed(watch::Receiver<Option<HandoffReleaseCount>>),
}

impl ReleaseWatch {
    /// Resolves to true with the next such release of the node, or once the node runs again, and to
    /// false once the node can no longer be followed.
    pub(in crate::runtime) async fn changed(&mut self) -> bool {
        let changed = match self {
            Self::Own(releases) => releases.changed().await,
            Self::Followed(counts) => counts.changed().await,
        };
        changed.is_ok()
    }

    /// Answers a node that holds the count `held` once the followed node's count differs from it.
    /// `run` is the run this node is in, for which it counts what it does itself.
    async fn answer(
        &mut self,
        run: ClusterNodeIncarnation,
        held: Option<HandoffReleaseCount>,
    ) -> HandoffReleasesAnswer {
        match self {
            Self::Own(releases) => {
                let count = |released: u64| HandoffReleaseCount { run, released };
                if let Ok(released) = releases
                    .wait_for(|released| Some(count(*released)) != held)
                    .await
                {
                    return HandoffReleasesAnswer::Counted(count(*released));
                }
            }
            Self::Followed(counts) => {
                if let Ok(counted) = counts
                    .wait_for(|counted| counted.is_some() && *counted != held)
                    .await
                    && let Some(count) = *counted
                {
                    return HandoffReleasesAnswer::Counted(count);
                }
            }
        }
        HandoffReleasesAnswer::CannotFollow
    }
}

/// What this node did that can end a wait for a planned move, and what something waits for that
/// other nodes do.
pub(in crate::runtime) struct HandoffReleases {
    /// How many holds of planned moves this run of the node has released.
    holds_ended: watch::Sender<u64>,
    /// How often this run of the node has changed its partition services.
    services_changed: watch::Sender<u64>,
    /// The count that was answered last for each release that something waits for, none until the
    /// first answer. An entry lives as long as its follower, which leaves once nobody waits.
    followed: DashMap<FollowedRelease, watch::Sender<Option<HandoffReleaseCount>>, RandomState>,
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
    /// waiter that looks again finds the change: the units a hold kept are free, the service has
    /// taken its place, or the partitions have left their count change.
    pub(in crate::runtime) fn announce(&self, release: HandoffRelease) {
        self.count_of(release).send_modify(|released| {
            *released = released
                .checked_add(1)
                .assured("one run of a node counts fewer than 2^64 releases");
        });
    }

    /// Changes from now on with every `release` of this node.
    pub(in crate::runtime) fn subscribe(&self, release: HandoffRelease) -> ReleaseWatch {
        ReleaseWatch::Own(self.count_of(release).subscribe())
    }

    /// Whether anything waits for the next `release` of this node.
    #[cfg(test)]
    pub(in crate::runtime) fn is_awaited(&self, release: HandoffRelease) -> bool {
        self.count_of(release).receiver_count() > 0
    }

    /// Follows what `followed` names. `ask` asks for that count, once it differs from the one named.
    /// The watch comes with the first answer, and changes from then on with every such release of
    /// the node and whenever the node runs again. Without an answer there is none, and it closes once
    /// the node can no longer be followed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter joins a node's follower once, when it meets a unit a move holds"
        )
    )]
    async fn follow<Asking>(
        releases: &Arc<Self>,
        followed: FollowedRelease,
        ask: impl Fn(Option<HandoffReleaseCount>) -> Asking + Send + 'static,
    ) -> Option<ReleaseWatch>
    where
        Asking: Future<Output = error_stack::Result<HandoffReleasesAnswer, RequestError>>
            + Send
            + 'static,
    {
        let mut counts = match releases.followed.entry(followed) {
            Entry::Occupied(followed) => followed.get().subscribe(),
            Entry::Vacant(unfollowed) => {
                let (counts, waiter) = watch::channel(None);
                let follower = ReleasesFollower {
                    releases: releases.clone(),
                    followed: unfollowed.key().clone(),
                    counts: counts.clone(),
                };
                unfollowed.insert(counts);
                nervix_primitives::task::spawn(follower.run(ask));
                waiter
            }
        };
        if counts.wait_for(Option::is_some).await.is_err() {
            return None;
        }
        Some(ReleaseWatch::Followed(counts))
    }
}

/// Keeps one question about a node's releases of one kind open for as long as something waits for
/// them.
struct ReleasesFollower {
    releases: Arc<HandoffReleases>,
    followed: FollowedRelease,
    /// The count that was answered last, shared with whoever waits.
    counts: watch::Sender<Option<HandoffReleaseCount>>,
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
        Asking: Future<Output = error_stack::Result<HandoffReleasesAnswer, RequestError>>,
    {
        loop {
            nervix_primitives::task::consume_budget().await;
            let held = *self.counts.borrow();
            let answer = nervix_primitives::select! {
                biased;
                () = self.counts.closed() => None,
                answer = ask(held) => Some(answer),
            };
            match answer {
                Some(Ok(HandoffReleasesAnswer::Counted(count))) => {
                    self.counts.send_replace(Some(count));
                }
                Some(Ok(HandoffReleasesAnswer::CannotFollow)) => {
                    tracing::debug!(
                        node = %self.followed.node,
                        asked = %self.followed.asked,
                        release = ?self.followed.release,
                        "a node cannot follow another one that can end a wait for a planned move"
                    );
                    return self.give_up();
                }
                Some(Err(error)) => {
                    tracing::debug!(
                        node = %self.followed.node,
                        asked = %self.followed.asked,
                        release = ?self.followed.release,
                        error = %format_args!("{error:#}"),
                        "a node cannot be asked what can end a wait for a planned move"
                    );
                    return self.give_up();
                }
                None => {
                    // A waiter joins under the entry, so the follower either leaves before one does
                    // or goes on for it with the count it holds.
                    let left = self
                        .releases
                        .followed
                        .remove_if(&self.followed, |_, counts| counts.receiver_count() == 0);
                    if left.is_some() {
                        return;
                    }
                }
            }
        }
    }

    /// Ends every wait for a node that can no longer be followed. The counts close with their
    /// follower, and whoever waits then looks again instead of waiting for nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a follower leaves the shared map once")
    )]
    fn give_up(self) {
        self.releases.followed.remove(&self.followed);
    }
}

impl Runtime {
    /// Answers `request` in this node's run `run`, the one it is in, once the count of the node it
    /// names differs from the one the asker holds. This node follows any other node for the asker,
    /// for as long as that one waits for the answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a node asks this only while something there waits for a planned move"
        )
    )]
    pub(crate) async fn answer_handoff_releases(
        &self,
        run: ClusterNodeIncarnation,
        request: HandoffReleasesRequest,
    ) -> HandoffReleasesAnswer {
        let followed = FollowedRelease::of(&request.node, request.release);
        let Some(mut releases) = self.follow_handoff_releases(followed).await else {
            return HandoffReleasesAnswer::CannotFollow;
        };
        releases.answer(run, request.held).await
    }

    /// Follows what `followed` names. Once this resolves, the watch changes with every such release
    /// of the node and whenever the node runs again. It resolves to none when the node cannot be
    /// followed, and the watch closes once it no longer can.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a waiter follows a node's releases once, when it meets a unit a move holds"
        )
    )]
    pub(in crate::runtime) async fn follow_handoff_releases(
        &self,
        followed: FollowedRelease,
    ) -> Option<ReleaseWatch> {
        let releases = &self.inner.handoff_releases;
        let dispatcher = match self.inner.remote_dispatcher.load_full() {
            Some(dispatcher) if *dispatcher.local_node_id() != followed.node => dispatcher,
            // The node itself, or one that joined no cluster and so knows no other.
            Some(_) | None => return Some(releases.subscribe(followed.release)),
        };
        // A node that would ask itself about another one asks that one.
        let followed = if followed.asked == *dispatcher.local_node_id() {
            FollowedRelease::of(&followed.node, followed.release)
        } else {
            followed
        };
        let asking = followed.clone();
        HandoffReleases::follow(releases, followed, move |held| {
            let dispatcher = dispatcher.clone();
            let FollowedRelease {
                node,
                release,
                asked,
            } = asking.clone();
            async move {
                let request = HandoffReleasesRequest {
                    node,
                    release,
                    held,
                };
                dispatcher
                    .retry::<HandoffReleasesRequest>(&asked)
                    .until_answered(|| dispatcher.request(&asked, request.clone()))
                    .await
            }
        })
        .await
    }
}

#[cfg(test)]
#[path = "handoff_releases_fixtures.rs"]
pub(in crate::runtime) mod test_fixtures;

#[cfg(test)]
#[path = "handoff_releases_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "handoff_releases_shuttle_tests.rs"]
mod shuttle_tests;
