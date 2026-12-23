//! What the owner of a parametrizer partition knows of the tables its followers hold, and the round
//! that brings them to its own.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table revision each follower last confirmed, what a follower is told next, and
//!   the round that tells every follower within reach.
//! - **Depends on.** The owner's table revisions, and a carrier that knows whom it reaches, stores
//!   the registry and takes one message to a follower.
//! - **Must not know.** Branch keys, eviction, the transport or how a follower applies a change.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeMap, future::Future};

use super::*;

/// The table revision each follower of one partition last confirmed to its owner.
///
/// Only a follower's own answer moves its revision. News that was cut short, refused or never sent
/// leaves the follower where it was while the owner's table moves on. So the owner finds it behind
/// afterwards, and knows that the next change alone would leave out what the follower missed.
#[derive(Debug)]
pub(super) struct PartitionFollowers {
    /// Absent for a follower that has confirmed no table of this owner.
    confirmed: BTreeMap<ClusterNodeName, Option<u64>>,
}

impl PartitionFollowers {
    /// The followers on `nodes`. None of them has confirmed a table of this owner yet.
    pub(super) fn new(nodes: impl IntoIterator<Item = ClusterNodeName>) -> Self {
        Self {
            confirmed: nodes.into_iter().map(|node| (node, None)).collect(),
        }
    }

    /// Every node that follows the partition.
    pub(super) fn nodes(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.confirmed.keys()
    }

    /// Follow a newly applied schedule that keeps this owner. `nodes` join the followers the owner
    /// already has, the entry points that enrolled themselves among them. Any follower may have
    /// installed the partition anew with that schedule, so each one gets the complete table again.
    pub(super) fn reschedule(&mut self, nodes: &[ClusterNodeName]) {
        self.tell_all_again();
        for node in nodes {
            self.confirmed.entry(node.clone()).or_insert(None);
        }
    }

    /// Bring every follower the complete table again, whatever it confirmed.
    pub(super) fn tell_all_again(&mut self) {
        for confirmed in self.confirmed.values_mut() {
            *confirmed = None;
        }
    }

    /// Bring `follower` the complete table again. It said that it holds no table of this owner, as
    /// one that started again since it confirmed the last one does.
    pub(super) fn tell_again(&mut self, follower: &ClusterNodeName) {
        if let Some(confirmed) = self.confirmed.get_mut(follower) {
            *confirmed = None;
        }
    }

    /// Add the entry point on `node` to the followers. Returns whether it was not one of them.
    pub(super) fn enroll(&mut self, node: &ClusterNodeName) -> bool {
        if self.confirmed.contains_key(node) {
            return false;
        }
        self.confirmed.insert(node.clone(), None);
        true
    }

    /// The followers that have not confirmed the table at `version`.
    fn behind(&self, version: u64) -> Vec<ClusterNodeName> {
        self.confirmed
            .iter()
            .filter(|(_, confirmed)| **confirmed != Some(version))
            .map(|(follower, _)| follower.clone())
            .collect()
    }

    fn confirmed_by(&self, follower: &ClusterNodeName) -> Option<u64> {
        self.confirmed.get(follower).copied().flatten()
    }

    fn confirm(&mut self, follower: ClusterNodeName, version: u64) {
        self.confirmed.insert(follower, Some(version));
    }
}

/// How the news of a partition's owner leaves its node.
pub(super) trait FollowerNews {
    /// Whether `follower` is within reach now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "an owner asks for a follower that is behind before it answers a place or an \
                      activity report"
        )
    )]
    fn reaches(&self, follower: &ClusterNodeName) -> bool;

    /// Store the registry `owner` decides from, if it changed since it was stored last.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the registry is stored before a follower that missed a change gets the \
                      complete table"
        )
    )]
    fn store(&self, owner: &mut ParametrizerPartition) -> Result<(), RemoteOperationFailure>;

    /// Take `news` to `follower`. Returns the table the follower holds afterwards.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each branch-table revision is sent to a follower once, and again only as \
                      the complete table after the follower missed it"
        )
    )]
    fn tell(
        &self,
        follower: &ClusterNodeName,
        news: BranchPublicationRequest,
    ) -> impl Future<Output = Result<HeldBranchTable, RemoteOperationFailure>> + Send;
}

impl ParametrizerPartition {
    /// Whether every follower `news` reaches holds this owner's table.
    pub(super) fn followers_are_current(&self, news: &impl FollowerNews) -> bool {
        self.followers
            .confirmed
            .iter()
            .all(|(follower, confirmed)| {
                *confirmed == Some(self.table.version) || !news.reaches(follower)
            })
    }

    /// Bring every follower `news` reaches to this owner's table, and return once each of them
    /// confirmed it.
    ///
    /// `change` is the decision that made the table what it is now. A follower that confirmed the
    /// revision before it gets that change alone. Any other follower that is behind gets the
    /// complete table, because it missed something. A follower out of reach is passed over and
    /// stays behind, so a later round brings it the complete table.
    ///
    /// One follower's failure does not keep the news from the others. The first failure is returned
    /// after all of them were told, and the followers that failed stay behind.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one round tells the followers of a changed branch-table revision, or of one \
                      they missed"
        )
    )]
    pub(super) async fn tell_followers(
        &mut self,
        change: Option<&BranchTablePublication>,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        // The caller holds this owner until the round ends, so the table stays the same.
        let version = self.table.version;
        let mut failure = None;
        for follower in self.followers.behind(version) {
            nervix_primitives::task::consume_budget().await;
            if !news.reaches(&follower) {
                continue;
            }
            if let Some(change) = change
                && self.followers.confirmed_by(&follower) == Some(change.follows)
            {
                let told = news
                    .tell(&follower, BranchPublicationRequest::Publish(change.clone()))
                    .await;
                match told {
                    Ok(held) if held.version == Some(version) => {
                        self.followers.confirm(follower, version);
                        continue;
                    }
                    // The follower lost the table it had confirmed, as when its node restarted.
                    // The change is not enough for it any more.
                    Ok(_) => {}
                    Err(error) => {
                        failure.get_or_insert(error);
                        continue;
                    }
                }
            }
            // The complete table can show a removal that could not be stored when it was decided.
            // A follower drops that branch's state for good, so the registry is stored first. A
            // registry that cannot be stored holds the complete table back from every follower.
            news.store(self)?;
            let told = news
                .tell(
                    &follower,
                    BranchPublicationRequest::ReplaceTable {
                        subject: self.subject.clone(),
                        version,
                    },
                )
                .await;
            match told {
                Ok(held) if held.version == Some(version) => {
                    self.followers.confirm(follower, version);
                }
                Ok(_) => {
                    failure.get_or_insert_with(|| {
                        RemoteOperationFailure::failed(
                            subject_failure(&self.subject),
                            "a follower holds another table revision than the one it was sent",
                        )
                    });
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        match failure {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "follower_round_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "follower_round_shuttle_tests.rs"]
mod shuttle_tests;
