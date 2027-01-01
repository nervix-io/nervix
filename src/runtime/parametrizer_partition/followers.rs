//! What the owner of a parametrizer partition knows of the tables its followers hold, and the round
//! that brings them to its own.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table revision each follower last confirmed, which followers run no graph and
//!   need no table, what a follower is told next, the round that tells every follower within reach,
//!   whether each node with state of a moved key has the table that names it, and the answer to a
//!   follower that asks whether its table is still the owner's.
//! - **Depends on.** The owner's table revisions, the nodes its transition says may keep state of a
//!   key, and a carrier that knows whom it reaches, stores the registry and takes one message to a
//!   follower.
//! - **Must not know.** Branch keys, eviction, the transport or how a follower applies a change.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeMap, future::Future};

use super::*;

/// What a partition's owner knows of the table on one follower's node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FollowerTable {
    /// The follower confirmed no table of this owner, or did not answer the owner's latest news.
    Unconfirmed,
    /// The follower confirmed the table at this revision.
    Confirmed(u64),
    /// The follower's node runs no graph, as it answered the owner's latest news. It runs no part
    /// of any branch, so it needs no table until it runs graphs.
    WithoutGraphs,
}

impl FollowerTable {
    /// Whether `change` alone can be enough for the follower. It is for one that confirmed the
    /// revision before it. One that ran no graph may have started since and read the owner's table
    /// by itself, and the change asks it so without the whole table.
    fn may_lack_only(self, change: &BranchTablePublication) -> bool {
        match self {
            Self::Unconfirmed => false,
            Self::Confirmed(version) => version == change.follows,
            Self::WithoutGraphs => true,
        }
    }
}

/// What the owner of one partition knows of the tables its followers hold.
///
/// Only a follower's own answer says what it holds. News that was cut short or refused leaves the
/// follower without a confirmed table, and news that was never sent leaves it at a revision the
/// owner's table has moved past. So the owner finds it behind afterwards, and knows that the next
/// change alone would leave out what the follower missed.
#[derive(Debug)]
pub(super) struct PartitionFollowers {
    tables: BTreeMap<ClusterNodeName, FollowerTable>,
}

impl PartitionFollowers {
    /// The followers on `nodes`. None of them has confirmed a table of this owner yet.
    pub(super) fn new(nodes: impl IntoIterator<Item = ClusterNodeName>) -> Self {
        Self {
            tables: nodes
                .into_iter()
                .map(|node| (node, FollowerTable::Unconfirmed))
                .collect(),
        }
    }

    /// Every node that follows the partition.
    pub(super) fn nodes(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.tables.keys()
    }

    /// Whether `node` follows the partition.
    pub(super) fn follows(&self, node: &ClusterNodeName) -> bool {
        self.tables.contains_key(node)
    }

    /// Follow a newly applied schedule that keeps this owner. `nodes` join the followers the owner
    /// already has, the entry points that enrolled themselves among them. Any follower may have
    /// installed the partition anew with that schedule, or run its first graphs since, so each one
    /// gets the complete table again.
    pub(super) fn reschedule(&mut self, nodes: &[ClusterNodeName]) {
        self.tell_all_again();
        for node in nodes {
            self.tables
                .entry(node.clone())
                .or_insert(FollowerTable::Unconfirmed);
        }
    }

    /// Bring every follower the complete table again, whatever it confirmed.
    pub(super) fn tell_all_again(&mut self) {
        for table in self.tables.values_mut() {
            *table = FollowerTable::Unconfirmed;
        }
    }

    /// Bring `follower` the complete table again. It said that it holds no table of this owner, as
    /// one that started again since it confirmed the last one does.
    pub(super) fn tell_again(&mut self, follower: &ClusterNodeName) {
        if let Some(table) = self.tables.get_mut(follower) {
            *table = FollowerTable::Unconfirmed;
        }
    }

    /// Add `node`, whose entry point asks for a branch or which asks for the table itself, to the
    /// followers. A node that asks runs graphs, whatever it answered before. Returns whether it was
    /// not a follower that runs graphs until now.
    pub(super) fn enroll(&mut self, node: &ClusterNodeName) -> bool {
        match self.tables.get(node) {
            Some(FollowerTable::Unconfirmed | FollowerTable::Confirmed(_)) => false,
            Some(FollowerTable::WithoutGraphs) | None => {
                self.tables.insert(node.clone(), FollowerTable::Unconfirmed);
                true
            }
        }
    }

    /// The followers that have not confirmed the table at `version`, the ones without graphs among
    /// them.
    fn behind(&self, version: u64) -> Vec<ClusterNodeName> {
        self.tables
            .iter()
            .filter(|(_, table)| **table != FollowerTable::Confirmed(version))
            .map(|(follower, _)| follower.clone())
            .collect()
    }

    /// What the owner knows of the table on `follower`.
    fn table_of(&self, follower: &ClusterNodeName) -> FollowerTable {
        match self.tables.get(follower) {
            Some(table) => *table,
            None => FollowerTable::Unconfirmed,
        }
    }

    /// Takes what the owner knew of the table on `follower` before it tells it something. Nothing
    /// is known of it from then on until the follower answers, so a round that ends in between
    /// leaves it behind.
    fn question(&mut self, follower: &ClusterNodeName) -> FollowerTable {
        self.tables
            .insert(follower.clone(), FollowerTable::Unconfirmed)
            .unwrap_or(FollowerTable::Unconfirmed)
    }

    fn answered(&mut self, follower: ClusterNodeName, table: FollowerTable) {
        self.tables.insert(follower, table);
    }

    /// Whether the follower on `node` confirmed the table at `version`. One that ran no graph when
    /// it was told last confirmed none.
    fn confirmed(&self, node: &ClusterNodeName, version: u64) -> bool {
        self.tables.get(node) == Some(&FollowerTable::Confirmed(version))
    }
}

/// Why a follower did not take a partition owner's news.
#[derive(Debug)]
pub(super) enum FollowerTellRefusal {
    /// The follower runs no graph (or has not prepared its first revision yet).
    RunsNoGraph,
    /// The follower left the cluster while the news was in flight.
    LeftCluster,
    /// Another operation or transport refusal while the follower remained reachable.
    Operation(RemoteOperationFailure),
}

impl From<BranchExchangeRefusal> for FollowerTellRefusal {
    fn from(refusal: BranchExchangeRefusal) -> Self {
        match refusal {
            BranchExchangeRefusal::RunsNoGraph => Self::RunsNoGraph,
            BranchExchangeRefusal::Operation(failure) => Self::Operation(failure),
        }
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
    ) -> impl Future<Output = Result<HeldBranchTable, FollowerTellRefusal>> + Send;
}

impl ParametrizerPartition {
    /// Whether every follower `news` reaches holds this owner's table, or ran no graph when it was
    /// told last.
    pub(super) fn followers_are_current(&self, news: &impl FollowerNews) -> bool {
        self.followers.tables.iter().all(|(follower, table)| {
            let current = match table {
                FollowerTable::Unconfirmed => false,
                FollowerTable::Confirmed(version) => *version == self.table.version,
                FollowerTable::WithoutGraphs => true,
            };
            current || !news.reaches(follower)
        })
    }

    /// A node that may keep state of a key this owner took over from `holder`, and has not confirmed
    /// the owner's table, which names the key. None once every such node has, and none outside a
    /// transition, where no key is left to move.
    ///
    /// The nodes of both units count. The former one keeps a key's state until the new one claims
    /// it, and a materialized relay's new unit can have the key's row before this partition has the
    /// key. It makes no difference whether a node is within reach or runs graphs. One that is not,
    /// or does not, holds back no answer of the owner, but it still has its state.
    pub(super) fn keeper_without_table(&self, holder: Unit) -> Option<&ClusterNodeName> {
        let transition = self.transition.as_ref()?;
        for unit in [holder, transition.unit.unit] {
            let Some(keepers) = transition.keepers_of(unit) else {
                continue;
            };
            for keeper in keepers {
                if !self.followers.confirmed(keeper, self.table.version) {
                    return Some(keeper);
                }
            }
        }
        None
    }

    /// Whether a follower `news` reaches ran no graph when it was told last.
    pub(super) fn reaches_followers_without_graphs(&self, news: &impl FollowerNews) -> bool {
        self.followers.tables.iter().any(|(follower, table)| {
            *table == FollowerTable::WithoutGraphs && news.reaches(follower)
        })
    }

    /// Bring every follower `news` reaches to this owner's table, and return once each of them
    /// confirmed it, or answered that it runs no graph.
    ///
    /// `change` is the decision that made the table what it is now. A follower that confirmed the
    /// revision before it gets that change alone. Any other follower that is behind gets the
    /// complete table, because it missed something. A follower out of reach is passed over and
    /// stays behind, so a later round brings it the complete table.
    ///
    /// A follower that runs no graph is passed over too, as one whose node is down. It hears of
    /// every change all the same, so the first one after it started brings it the owner's table.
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
            let known = self.followers.question(&follower);
            if let Some(change) = change
                && known.may_lack_only(change)
            {
                let told = news
                    .tell(&follower, BranchPublicationRequest::Publish(change.clone()))
                    .await;
                match told {
                    Ok(held) if held.version == Some(version) => {
                        self.followers
                            .answered(follower, FollowerTable::Confirmed(version));
                        continue;
                    }
                    // The follower lost the table it had confirmed, as when its node restarted, or
                    // runs its first graphs since it was told last. The change is not enough.
                    Ok(_) => {}
                    Err(FollowerTellRefusal::RunsNoGraph) => {
                        self.followers
                            .answered(follower, FollowerTable::WithoutGraphs);
                        continue;
                    }
                    Err(FollowerTellRefusal::LeftCluster) => {
                        continue;
                    }
                    Err(FollowerTellRefusal::Operation(error)) => {
                        if news.reaches(&follower) {
                            failure.get_or_insert(error);
                        }
                        continue;
                    }
                }
            }
            // A registry with an unstored removal, transition step or WASM record holds the
            // complete table back from every follower until it is stored.
            if self.needs_store_before_table() {
                news.store(self)?;
            }
            if let Err(error) = self.send_table(&follower, news).await
                && news.reaches(&follower)
            {
                failure.get_or_insert(error);
            }
        }
        match failure {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    /// Bring `follower`, which holds `held` and asks whether that is still the owner's table, to
    /// this owner's table, and return once it holds it.
    ///
    /// The follower's node may have been out of reach, or stood still, without noticing. The owner
    /// knows what it missed: a follower that confirmed this table was told of every change since,
    /// and any other gets the complete table. A follower that names no table lost the one it
    /// confirmed, as a restarted node has, so it gets the table again too.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a follower asks once for each time its node restored branches that this \
                      table decides about, and once for the records its relays kept of branches \
                      they could not ask about"
        )
    )]
    pub(super) async fn confirm_follower(
        &mut self,
        follower: &ClusterNodeName,
        held: HeldBranchTable,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        self.followers.enroll(follower);
        let current = FollowerTable::Confirmed(self.table.version);
        if held.version.is_some() && self.followers.table_of(follower) == current {
            return Ok(());
        }
        if self.needs_store_before_table() {
            news.store(self)?;
        }
        self.followers.question(follower);
        self.send_table(follower, news).await?;
        if self.followers.table_of(follower) == current {
            Ok(())
        } else {
            // The follower's graphs ended after it asked. It asks again if it needs the answer.
            Err(RemoteOperationFailure::not_ready(subject_failure(
                &self.subject,
            )))
        }
    }

    /// Send `follower` the complete table, and record what it holds afterwards.
    ///
    /// The complete table can show a removal that could not be stored when it was decided. A
    /// follower drops that branch's state for good, so the caller stores the registry first.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a follower gets the complete table once for each time it missed a \
                      branch-table revision"
        )
    )]
    async fn send_table(
        &mut self,
        follower: &ClusterNodeName,
        news: &impl FollowerNews,
    ) -> Result<(), RemoteOperationFailure> {
        let version = self.table.version;
        let told = news
            .tell(
                follower,
                BranchPublicationRequest::ReplaceTable {
                    subject: self.subject.clone(),
                    version,
                },
            )
            .await;
        match told {
            Ok(held) if held.version == Some(version) => {
                self.followers
                    .answered(follower.clone(), FollowerTable::Confirmed(version));
                Ok(())
            }
            Ok(_) => Err(RemoteOperationFailure::failed(
                subject_failure(&self.subject),
                "a follower holds another table revision than the one it was sent",
            )),
            Err(FollowerTellRefusal::RunsNoGraph) => {
                self.followers
                    .answered(follower.clone(), FollowerTable::WithoutGraphs);
                Ok(())
            }
            Err(FollowerTellRefusal::LeftCluster) => Ok(()),
            Err(FollowerTellRefusal::Operation(error)) => Err(error),
        }
    }
}

#[cfg(test)]
#[path = "follower_round_tests.rs"]
pub(super) mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "follower_round_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "published_table_shuttle_tests.rs"]
mod read_shuttle_tests;
