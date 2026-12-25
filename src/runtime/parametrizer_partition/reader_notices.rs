//! What the nodes whose sessions read a partition's branches hear of the branches that end.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which nodes have sessions that read the partition's branches, what the partition's
//!   owner and the node of a relay tell them about branches that take nothing new any more, what a
//!   node does with that word, and which count the rows for its sessions belong to.
//! - **Depends on.** The owner's list of such branches, the domain's relays, the interest in them
//!   that the cluster announced, this node's counts and typed interconnect requests.
//! - **Must not know.** How a session queues or drops rows, what a row holds, or why a branch ends.
//!
//! A `BLOCKING` session that stopped reading holds back its relay until the branch of the rows it
//! has yet to read takes nothing new any more. The session can be on a node that runs no part of the
//! domain's graph. Such a node follows no partition, and no answer of an owner waits for it. A task
//! on the owner's node tells it which branches began to drain or were removed, after every follower
//! has heard it.
//!
//! Rows of the branch can be on their way to the session meanwhile. So the node that hands a relay's
//! rows on looks at their branch once the session's node has them, and says so if the branch takes
//! nothing new any more. If the relay's node has yet to hear that, so have the nodes with sessions,
//! and the owner's word finds the rows there.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::future::Future;

use futures_util::future::join_all;
use nervix_models::RelayName;

use super::{
    expiry::{branch_pages, named_branches, page_limit},
    *,
};
use crate::runtime::{
    DomainRoutingSnapshot, RelayRecordBatch, SubscriptionInterestIndex,
    remote_dispatch::RemoteDispatcher,
};

/// What a partition's owner has to tell the nodes with sessions.
struct EndedBranches {
    /// The branches that take nothing new any more.
    branches: Vec<NamedBranch>,
    /// The nodes that follow the owner, whose table tells them the same.
    followers: BTreeSet<ClusterNodeName>,
}

/// Whoever tells the nodes with sessions of a partition's branches which of them end.
trait ReaderNotices {
    /// Tell these nodes of the branches that `ended` in the partition `subject`, and return once
    /// each of them has heard it or left the cluster.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the nodes whose sessions read a branch hear of its drain and of its removal"
        )
    )]
    fn tell_readers(
        &self,
        subject: &BranchPartitionSubject,
        ended: &EndedBranches,
    ) -> impl Future<Output = ()> + Send;
}

/// The nodes with a session that reads a relay of the partition's branches, by the relays `routing`
/// knows and the `interests` the cluster announced.
pub(super) fn nodes_with_readers<'interests>(
    subject: &BranchPartitionSubject,
    routing: &DomainRoutingSnapshot,
    interests: &'interests SubscriptionInterestIndex,
) -> BTreeSet<&'interests ClusterNodeName> {
    let mut nodes = BTreeSet::new();
    for (relay, parametrization) in &routing.relay_parametrizations {
        if parametrization.parametrizer() != Some(&subject.parametrizer) {
            continue;
        }
        if let Some(interested) = interests.nodes(subject.domain.as_str(), relay.as_str()) {
            nodes.extend(interested.keys());
        }
    }
    nodes
}

impl ParametrizerPartition {
    fn take_ended_branches(&mut self) -> EndedBranches {
        EndedBranches {
            branches: std::mem::take(&mut self.ended),
            followers: self.followers.nodes().cloned().collect(),
        }
    }
}

impl ReaderNotices for Runtime {
    async fn tell_readers(&self, subject: &BranchPartitionSubject, ended: &EndedBranches) {
        if ended.branches.is_empty() {
            return;
        }
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        // A domain that starts has its partitions before its routing, and no session reads it yet.
        let Some(routing) = self.domain_routing(&subject.domain) else {
            return;
        };
        let interests = dispatcher.subscription_interests();
        let mut readers = nodes_with_readers(subject, &routing.load(), &interests);
        readers
            .retain(|node| *node != dispatcher.local_node_id() && !ended.followers.contains(*node));
        if readers.is_empty() {
            return;
        }
        for page in branch_pages(page_limit(&dispatcher), &ended.branches) {
            nervix_primitives::task::consume_budget().await;
            // The answer tells what the node has in motion of them, and nobody asked for that. A
            // node that started to follow the owner meanwhile gets its whole table once more.
            let notice = BranchOwnershipRequest::ReadWork {
                subject: subject.clone(),
                row_holders: Vec::new(),
                standing: AskedStanding::Draining,
                branches: page.iter().map(NamedBranch::reference).collect(),
            };
            tell_nodes(&dispatcher, readers.iter().copied(), &notice).await;
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a relay owner tells the nodes with sessions of a branch whose last rows it \
                  hands on, and those nodes take its word and count the rows they are handed"
    )
)]
impl Runtime {
    /// Start the task that tells the nodes with sessions of the partition's branches which of them
    /// take nothing new any more. Whoever keeps the handle ends the task.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the maintenance of an owned partition starts one task for these notices"
        )
    )]
    pub(super) fn start_reader_notices(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) -> AbortOnDropHandle<()> {
        let notices = follow_ended_branches(self.clone(), service.clone());
        AbortOnDropHandle::new(nervix_primitives::task::spawn(notices))
    }

    /// Tell the other nodes with sessions that read `relay` if the branch of `batch`, which its
    /// owner on this node has just handed to them, takes nothing new any more.
    pub(in crate::runtime) async fn tell_readers_of_ended_branch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        parametrizer: Option<&ParametrizerName>,
        batch: &RelayRecordBatch,
    ) {
        if !batch.is_left_to_sessions() {
            return;
        }
        let (Some(parametrizer), Some(key), Some(branch)) =
            (parametrizer, &batch.key, batch.acks.branch())
        else {
            return;
        };
        if branch.is_living() {
            return;
        }
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let Ok(service) = self.installed_partition_service(domain, parametrizer, unit) else {
            return;
        };
        let interests = dispatcher.subscription_interests();
        let Some(interested) = interests.nodes(domain.as_str(), relay.as_str()) else {
            return;
        };
        let readers = interested
            .keys()
            .filter(|node| *node != dispatcher.local_node_id());
        let ended = NamedBranch {
            key: key.clone(),
            incarnation: branch.incarnation(),
        };
        let word = BranchOwnershipRequest::Ending {
            subject: service.subject.clone(),
            branches: vec![ended.reference()],
        };
        tell_nodes(&dispatcher, readers, &word).await;
    }

    /// Note that `branches`, whose rows another node handed to sessions here, take nothing new any
    /// more.
    pub(super) fn hear_ending_branches(
        &self,
        subject: &BranchPartitionSubject,
        branches: Vec<BranchReference>,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let service = self
            .branch_partition_service(subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        let branches = named_branches(subject, branches)?;
        service.hear_of_ending(&branches, &self.former_views(&service));
        Ok(BranchOwnershipAnswer::Reported)
    }

    /// The count by which the sessions here hear of the end of `key`'s branch of `incarnation`,
    /// whose rows another node handed to them under the partition `unit`. `None` when no partition
    /// on this node decides about the rows.
    ///
    /// The rows wait for nobody's answer, because the sender hands nothing else on until this node
    /// has taken them. A node that does not know the branch counts it from here on, and hears of
    /// its end as this module says.
    pub(in crate::runtime) fn branch_work_for_readers(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        if let Ok(addressed) = self.installed_partition_service(domain, parametrizer, unit)
            && let Some(work) = addressed.decided_work(key, incarnation)
        {
            return Some(work);
        }
        let service = self.partition_to_ask(domain, parametrizer, unit, key)?;
        if let Some(work) = service.decided_work(key, incarnation) {
            return Some(work);
        }
        if self.branch_is_over(&service, key, incarnation)
            || service.names_later_branch(key, incarnation)
        {
            return Some(service.ended_work(key, incarnation));
        }
        service.count_for_readers(key, incarnation, &self.former_views(&service))
    }
}

/// Have `readers` tell the nodes with sessions of the branches that end in the partition of
/// `service`, for as long as this node owns it.
///
/// The owner notes each of these branches as it decides, and then tells its followers under the same
/// lock. So once this task has the lock, every follower within reach has heard of those it takes.
/// Those that end while it tells the nodes of the ones before go together the next time.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "one round of notices at a time follows the changes that drain or remove \
                  branches of a partition"
    )
)]
async fn follow_ended_branches(
    readers: impl ReaderNotices,
    service: Arc<ParametrizerPartitionService>,
) {
    // Before the first look at the owner's branches, so that none that ends after it goes unseen.
    let mut removals = service.changes();
    let mut drains = service.drains();
    loop {
        nervix_primitives::task::consume_budget().await;
        let ended = {
            let mut guard = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short owner lock after changes that ended branches takes the names of these \
                 branches over",
                service.owner.lock().await,
            );
            let Some(owner) = guard.as_mut() else {
                return;
            };
            owner.take_ended_branches()
        };
        readers.tell_readers(&service.subject, &ended).await;
        let changed = nervix_primitives::select! {
            changed = removals.changed() => changed,
            changed = drains.changed() => changed,
        };
        if changed.is_err() {
            return;
        }
    }
}

/// Tell every one of `nodes` this `word` at once, and wait until each has answered or left the
/// cluster.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each page of branches that take nothing new any more goes once to the nodes \
                  whose sessions read them"
    )
)]
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the caller supplies the iteration over the names of these nodes, which it \
                  already holds"
    )
)]
async fn tell_nodes<'nodes>(
    dispatcher: &RemoteDispatcher,
    nodes: impl Iterator<Item = &'nodes ClusterNodeName>,
    word: &BranchOwnershipRequest,
) {
    join_all(nodes.map(|node| tell_node(dispatcher, node, word))).await;
}

/// Tell `node` this `word` until it answers, whatever the answer is. A node that refuses it has no
/// service for the partition's epoch, or another owner has the partition by now, and that one has
/// the branch as living. A node that leaves the cluster takes its sessions with it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each page of branches that take nothing new any more goes once to the nodes \
                  whose sessions read them"
    )
)]
async fn tell_node(
    dispatcher: &RemoteDispatcher,
    node: &ClusterNodeName,
    word: &BranchOwnershipRequest,
) {
    let answered = dispatcher
        .retry::<BranchOwnershipRequest>(node)
        .until_answered(|| dispatcher.request(node, word.clone()))
        .await;
    match answered {
        Ok(BranchOwnershipResponse { result: Ok(_), .. }) => {}
        Ok(BranchOwnershipResponse {
            result: Err(refusal),
            ..
        }) => tracing::debug!(
            %node,
            ?refusal,
            "a node with sessions refused to hear which of their branches take nothing new"
        ),
        Err(error) => tracing::debug!(
            %node,
            error = %format_args!("{error:#}"),
            "a node with sessions was not told which of their branches take nothing new"
        ),
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "reader_notices_shuttle_tests.rs"]
mod shuttle_tests;
