//! When a partition's owner drains and removes the branches whose `TTL` has passed.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which branches the owner asks the domain's nodes about, the rounds of those
//!   questions, what the answers change in the registry and the table, this node's own answers, and
//!   its reports of the draining branches that finished here.
//! - **Depends on.** The registry's order, the choices about a quiet and about a draining branch,
//!   this node's counts, where the installed schedule runs the units that hold rows, whether those
//!   on this node have their rows back, and typed interconnect requests.
//! - **Must not know.** What a count's holds travel with, Plexus text, message payloads or another
//!   partition's registry.
//!
//! A branch's `TTL` counts from the moment it is drained, and only the nodes know what it has in
//! motion. The owner keeps no copy of their counts: it asks every node about a branch that took no
//! input for its `TTL`, and holds no lock while it waits, so input goes on being placed and
//! reported. A branch that still finishes something it accepted counts its `TTL` on from there.
//! Any other one drains, which every node hears, and is removed once nothing of it is in motion on
//! any node. A draining branch that is not that far stays, and the node that finishes the last of
//! it says so.
//!
//! The nodes that run a part of the domain's graph follow the owner's table, which tells them how a
//! branch stands. A node that only listens for the graph's input follows no owner before it asked
//! that one for a branch, and none of the owner's answers waits for it. The owner asks it all the
//! same, because a record can wait there, and says with the question how the branches stand.
//!
//! A reorderer that starts again continues with the rows of its last copies, and those rows are in
//! motion too. So the owner names the reorderers it knows on each node, and a node answers for its
//! branches only once every one of them runs there and has its rows back. A window processor can
//! start again with a result that is due, which is in motion as well, so the owner names those too.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use futures_util::future::try_join_all;
use nervix_branches::{
    DrainingBranch, NodeRounds, NodeWork, QuietBranch, decide_draining_branch, decide_quiet_branch,
};
use nervix_interconnect::{BranchWorkReport, RetryEnd};
use nervix_models::{
    ClusterNodeIncarnation, NodeUnitRef, OwnershipStateComponent, ResolvedParametrization,
};

use super::*;
use crate::{
    registry::ExecutionNode,
    runtime::{ScheduledNodeTask, remote_dispatch::RemoteDispatcher},
};

/// What an owner keeps from one expiry scan to the next about the nodes it asks.
pub(super) struct BranchExpiry {
    /// The other nodes that run a part of the domain's graph, those that only listen for its input
    /// included. Each can hold something of any branch, so the owner decides nothing while one of
    /// them cannot answer.
    scheduled: Vec<ClusterNodeName>,
    /// Those who last said what they have in motion of the draining branches. A node that still
    /// finishes one of them says when it is done, for as long as its run lasts.
    heard: AskedNodes,
    /// Whether a node's word about a draining branch is missing, so that the next look asks about
    /// every draining branch.
    asks_again: bool,
}

/// One branch: its key, and the incarnation the partition gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct NamedBranch {
    pub(in crate::runtime) key: BranchKey,
    pub(in crate::runtime) incarnation: u64,
}

/// One run of a node, which the owner asks about branches.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeRun {
    node: ClusterNodeName,
    /// The incarnation of the node's process.
    incarnation: ClusterNodeIncarnation,
    /// Whether the node follows the owner, whose table then tells it how the branches stand that it
    /// is asked about. Any other node learns that with the question.
    follows: bool,
    /// The units of the partition there that start with the rows they held before.
    row_holders: Vec<NodeUnitRef>,
}

/// Everyone a scan asks: the other nodes, and this one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct AskedNodes {
    others: Vec<NodeRun>,
    /// The units of the partition on this node that start with the rows they held before.
    own_row_holders: Vec<NodeUnitRef>,
}

/// The units that start again with something of one partition's branches in motion, each with the
/// node it runs on: a reorderer with the rows of its last copies, a correlator with the records
/// it kept waiting, and a window processor with a result that is due.
struct RowHolders(Vec<(ClusterNodeName, NodeUnitRef)>);

/// The branches one scan looks at, and the nodes it asks about them.
struct ExpiryScan {
    dispatcher: StdArc<RemoteDispatcher>,
    nodes: AskedNodes,
    /// The living branches that took no input for their `TTL`.
    quiet: Vec<NamedBranch>,
    draining: Vec<NamedBranch>,
}

/// A branch with what every asked node said about it in one round.
pub(in crate::runtime) struct AskedBranch {
    pub(in crate::runtime) branch: NamedBranch,
    pub(in crate::runtime) answers: Vec<NodeWork>,
}

/// What two rounds of answers settled about draining branches.
pub(in crate::runtime) struct SettledBranches {
    /// The removal of those that are drained.
    pub(in crate::runtime) removal: Option<BranchTablePublication>,
    /// Those that something passed through between the rounds.
    moving: Vec<NamedBranch>,
    /// Whether a node had not heard that one of them is draining.
    unheard: bool,
}

/// Why an owner cannot tell what a branch has in motion.
#[derive(Debug, thiserror::Error)]
enum BranchWorkError {
    #[error("node '{node}' did not answer")]
    Unanswered { node: ClusterNodeName },
    #[error("node '{node}' cannot say it now: {failure}")]
    Refused {
        node: ClusterNodeName,
        failure: RemoteOperationFailure,
    },
    #[error("node '{node}' runs no graph yet, and is to bring back the rows it held")]
    WithoutGraphs { node: ClusterNodeName },
    #[error("node '{node}' returned an unexpected answer")]
    UnexpectedAnswer { node: ClusterNodeName },
    #[error("this node does not follow the owner's table yet")]
    NoTable,
    #[error(
        "{} '{}' has yet to get back the rows it held",
        .holder.kind.as_str(),
        .holder.identifier.as_str()
    )]
    RowsAwaited { holder: NodeRef },
    #[error("a node missed one of the owner's decisions")]
    Unheard,
    #[error("the partition moves, or this node installed it again meanwhile")]
    NotDeciding,
}

impl BranchWorkError {
    /// The follower that cannot say it because it holds no table of the partition `asked`, as when
    /// it started again. Only the owner gives it one. A node whose reorderer has yet to get its
    /// rows back names the reorderer instead, and needs nothing of the owner.
    fn follower_without_table(&self, asked: &BranchPartitionSubject) -> Option<&ClusterNodeName> {
        match self {
            Self::Refused {
                node,
                failure: RemoteOperationFailure::NotReady { subject },
            } if *subject == subject_failure(asked) => Some(node),
            Self::Refused { .. }
            | Self::Unanswered { .. }
            | Self::WithoutGraphs { .. }
            | Self::UnexpectedAnswer { .. }
            | Self::NoTable
            | Self::RowsAwaited { .. }
            | Self::Unheard
            | Self::NotDeciding => None,
        }
    }
}

impl BranchExpiry {
    pub(super) fn new(scheduled: &[ClusterNodeName]) -> Self {
        Self {
            scheduled: scheduled.to_vec(),
            heard: AskedNodes::default(),
            asks_again: false,
        }
    }

    /// Ask the nodes that a changed schedule places the domain's graph on.
    pub(super) fn follow_schedule(&mut self, scheduled: &[ClusterNodeName]) {
        self.scheduled = scheduled.to_vec();
    }

    /// Ask about every draining branch the next time.
    pub(super) fn ask_again(&mut self) {
        self.asks_again = true;
    }

    /// Whether a scan that asks `nodes` has to ask about every draining branch, because a node that
    /// would have said when it is done with one of them cannot be relied on. The scan makes good for
    /// it, unless it calls [`Self::ask_again`].
    fn asks_about_every_draining_branch(&mut self, nodes: &AskedNodes) -> bool {
        let asks_again = std::mem::take(&mut self.asks_again) || self.heard != *nodes;
        if asks_again {
            self.heard = nodes.clone();
        }
        asks_again
    }
}

impl NodeRun {
    /// What the node has in motion of the `branches` it was asked about, as its `answer` tells it.
    ///
    /// A node that runs no graph has taken nothing of any branch since it started. Once it runs
    /// some, it starts nothing in a branch before it has the owner's table, which says which ones
    /// drain. So it counts as one that is done with all of them, unless one of its units is to bring
    /// back the rows it held.
    fn work_told(
        &self,
        branches: usize,
        answer: BranchOwnershipResponse,
    ) -> error_stack::Result<Vec<NodeWork>, BranchWorkError> {
        let node = self.node.clone();
        let failure = match answer.result {
            Ok(BranchOwnershipAnswer::Work { reports }) if reports.len() == branches => {
                return Ok(reports.into_iter().map(work_of).collect());
            }
            Ok(_) => BranchWorkError::UnexpectedAnswer { node },
            Err(BranchExchangeRefusal::RunsNoGraph) if self.row_holders.is_empty() => {
                let done = NodeWork {
                    draining: true,
                    ..NodeWork::UNKNOWN
                };
                return Ok(vec![done; branches]);
            }
            Err(BranchExchangeRefusal::RunsNoGraph) => BranchWorkError::WithoutGraphs { node },
            Err(BranchExchangeRefusal::Operation(failure)) => {
                BranchWorkError::Refused { node, failure }
            }
        };
        Err(Report::new(failure))
    }
}

impl RowHolders {
    /// Those that `revision` schedules for the partition `subject`, whose keys each processor has in
    /// its unit of the same number. `None` while one of them runs nowhere: nobody can tell then
    /// which rows it comes back with.
    fn scheduled(revision: &ExecutionRevision, subject: &BranchPartitionSubject) -> Option<Self> {
        let mut holders = Vec::new();
        for node in revision.nodes.values() {
            let parametrizer = node
                .resolved_parametrization
                .as_ref()
                .and_then(ResolvedParametrization::parametrizer);
            if parametrizer != Some(&subject.parametrizer)
                || !Self::brings_something_back(node)
                || !node.units.contains_key(&subject.unit)
            {
                continue;
            }
            let runs_on = node.unit_execution_node(subject.unit)?;
            holders.push((
                runs_on.clone(),
                NodeUnitRef::new(node.identity(), subject.unit),
            ));
        }
        Some(Self(holders))
    }

    /// Whether a unit of `node` can start with something in motion that it had before.
    fn brings_something_back(node: &ExecutionNode) -> bool {
        node.keeps(OwnershipStateComponent::ReordererRows)
            || node.keeps(OwnershipStateComponent::CorrelatorRecords)
            || node.keeps(OwnershipStateComponent::WindowProcessor)
    }

    /// Those that run on `node`.
    fn on(&self, node: &ClusterNodeName) -> Vec<NodeUnitRef> {
        let mut units = Vec::new();
        for (runs_on, unit) in &self.0 {
            if runs_on == node {
                units.push(unit.clone());
            }
        }
        units
    }
}

impl NamedBranch {
    pub(super) fn reference(&self) -> BranchReference {
        BranchReference {
            key: BranchKey::to_remote_key(&Some(self.key.clone())),
            incarnation: self.incarnation,
        }
    }

    fn from_reference(reference: BranchReference) -> Option<Self> {
        Some(Self {
            key: BranchKey::from_remote_key(reference.key).ok().flatten()?,
            incarnation: reference.incarnation,
        })
    }

    pub(super) fn change(&self, kind: BranchDecisionKind) -> BranchDecisionChange {
        BranchDecisionChange {
            key: BranchKey::to_remote_key(&Some(self.key.clone())),
            incarnation: self.incarnation,
            kind,
        }
    }
}

fn report_of(work: NodeWork) -> BranchWorkReport {
    let NodeWork {
        draining,
        accepted,
        generated,
        taken,
        finished_at,
    } = work;
    BranchWorkReport {
        draining,
        accepted,
        generated,
        taken,
        finished_at,
    }
}

fn work_of(report: BranchWorkReport) -> NodeWork {
    let BranchWorkReport {
        draining,
        accepted,
        generated,
        taken,
        finished_at,
    } = report;
    NodeWork {
        draining,
        accepted,
        generated,
        taken,
        finished_at,
    }
}

impl ParametrizerPartition {
    /// Whether cluster activation has completed and its post-activation TTL grace window has
    /// elapsed at `now`.
    fn activation_grace_elapsed(&mut self, now: Timestamp) -> bool {
        if self.awaiting_activation {
            return false;
        }
        if let Some(floor) = self.activation_floor {
            if now
                .duration_since(floor)
                .is_none_or(|elapsed| elapsed < self.ttl)
            {
                return false;
            }
            self.activation_floor = None;
        }
        true
    }

    /// The living branches that took no input for their `TTL` at `now`, least recently active
    /// first. A branch that a claim still depends on where it is is not among them. A key held
    /// outside its partition that nothing claims leaves too, and a claimant that comes later finds
    /// it gone and starts it afresh. Each call begins one scan of the owner's part in a change of
    /// the partition count.
    pub(in crate::runtime) fn quiet_branches(&mut self, now: Timestamp) -> Vec<NamedBranch> {
        let ttl = self.ttl;
        let held_keys_stay = self
            .transition
            .as_mut()
            .is_some_and(|transition| transition.begin_expiry_scan(now, ttl));
        let idle = self.registry.idle_keys(now, ttl, |key, _| {
            !self.is_living(key)
                || self.is_kept_for_claim(key)
                || (held_keys_stay && self.holds_outside_place(key))
        });
        idle.into_iter()
            .filter_map(|key| {
                let incarnation = self.registry.incarnation_of(&key)?;
                Some(NamedBranch { key, incarnation })
            })
            .collect()
    }

    pub(super) fn draining_branches(&self) -> Vec<NamedBranch> {
        self.table
            .branches
            .iter()
            .filter(|(_, entry)| entry.standing == BranchTableStanding::Draining)
            .map(|(key, entry)| NamedBranch {
                key: key.clone(),
                incarnation: entry.incarnation,
            })
            .collect()
    }

    /// Whether the table still holds `branch`, and with `standing`.
    fn holds(&self, branch: &NamedBranch, standing: BranchTableStanding) -> bool {
        self.table.branches.get(&branch.key).is_some_and(|entry| {
            entry.incarnation == branch.incarnation && entry.standing == standing
        })
    }

    /// Settle what the nodes said after `now` was read about branches that were quiet then. A
    /// branch that had accepted work in hand counts its idle time on from there, and the others
    /// drain. Returns those, with the decision for the nodes to hear.
    pub(in crate::runtime) fn drain_idle_branches(
        &mut self,
        now: Timestamp,
        quiet: Vec<AskedBranch>,
    ) -> (Vec<AskedBranch>, Option<BranchTablePublication>) {
        let mut changes = Vec::new();
        let mut draining = Vec::new();
        // A claimant can have taken a key over while the nodes answered. A record of another key that
        // is held outside its place may wait behind that one.
        let keys_are_leaving = self
            .transition
            .as_ref()
            .is_some_and(OwnerTransition::gave_since_scan);
        for asked in quiet {
            let branch = &asked.branch;
            // The branch can have taken input, moved to another partition or been removed while the
            // nodes answered.
            if !self.holds(branch, BranchTableStanding::Living)
                || !self.registry.is_idle(&branch.key, now, self.ttl)
                || (keys_are_leaving && self.holds_outside_place(&branch.key))
            {
                continue;
            }
            match decide_quiet_branch(now, self.ttl, asked.answers.iter().copied()) {
                QuietBranch::IdleSince(at) => self.registry.count_idle_from(&branch.key, at),
                QuietBranch::Expired => {
                    self.table.drain_for_expiry(&branch.key);
                    changes.push(branch.change(BranchDecisionKind::Drain));
                    self.ended.push(branch.clone());
                    draining.push(asked);
                }
            }
        }
        if changes.is_empty() {
            return (draining, None);
        }
        self.advance_revision();
        (draining, Some(self.publish_changes(changes)))
    }

    /// Settle what the nodes said about draining branches in two successive rounds, and remove
    /// those that are drained.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the scan pairs the answers it already holds of its two rounds")
    )]
    pub(in crate::runtime) fn settle_draining_branches(
        &mut self,
        rounds: impl IntoIterator<Item = (AskedBranch, AskedBranch)>,
    ) -> SettledBranches {
        let mut changes = Vec::new();
        let mut removed = Vec::new();
        let mut moving = Vec::new();
        let mut unheard = false;
        for (before, now) in rounds {
            let branch = now.branch;
            // The key can have moved to another partition while the nodes answered.
            if !self.holds(&branch, BranchTableStanding::Draining) {
                continue;
            }
            let nodes = before.answers.into_iter().zip(now.answers);
            let decision = decide_draining_branch(nodes.map(|(before, now)| NodeRounds {
                before: Some(before),
                now,
            }));
            match decision {
                DrainingBranch::Drained => {
                    let may_go_on = self.may_have_given_away(&branch.key);
                    self.registry.remove(&branch.key);
                    self.table.remove(&branch.key);
                    Self::push_removal(
                        &mut changes,
                        branch.key.clone(),
                        branch.incarnation,
                        may_go_on,
                    );
                    removed.push(branch.key.clone());
                    // Rows of the branch can have reached a session after its node was told of the
                    // drain, when the node that sent them heard of it later. By now all have.
                    self.ended.push(branch);
                }
                DrainingBranch::Finishing => {}
                DrainingBranch::Moving => moving.push(branch),
                DrainingBranch::Unheard => unheard = true,
            }
        }
        let removal = (!changes.is_empty()).then(|| {
            self.withdraw_holdings(&removed);
            self.sync_held_branches();
            self.publish_changes(changes)
        });
        SettledBranches {
            removal,
            moving,
            unheard,
        }
    }
}

impl ParametrizerPartitionService {
    /// The draining branches that were finished since the last call: here, or, on the owner's node,
    /// on another one that said so.
    fn take_finished_branches(&self) -> Vec<NamedBranch> {
        // A branch can finish while the view that says it drains is still being stored.
        self.view_updates.wait_out();
        let view = self.view.load();
        let mut finished = Vec::new();
        for (key, entry) in view.branches.iter() {
            // Without the owner's table, a count alone knows whether its branch drains.
            if view.owner.is_some() && !entry.may_drain() {
                continue;
            }
            for work in entry.works() {
                if work.take_finished(self.view_generation()) {
                    finished.push(NamedBranch {
                        key: key.clone(),
                        incarnation: work.incarnation(),
                    });
                }
            }
        }
        finished
    }

    /// Have whoever looks for finished branches on this node look at `branches` again.
    fn note_finished_branches(&self, branches: &[NamedBranch]) {
        if branches.is_empty() {
            return;
        }
        let view = self.view.load();
        for branch in branches {
            if let Some(work) = view.work(&branch.key, branch.incarnation) {
                work.note_finished(self.view_generation());
            }
        }
        self.finished.notify_one();
    }

    /// Say of every draining branch that has nothing in motion here that it is finished. A node
    /// that takes in its partition's whole table does so, because what it said before can have gone
    /// with the service it installed this one in place of.
    pub(super) fn repeat_finished_branches(&self) {
        for entry in self.view.load().branches.values() {
            for work in entry.works() {
                work.repeat_finish(self.view_generation());
            }
        }
        self.finished.notify_one();
    }

    /// What this node has in motion of each of `branches`. `None` until this node follows the
    /// owner's table: something of a branch can then count here without the owner's name for it.
    fn work_in_motion(
        &self,
        branches: &[NamedBranch],
        former: &FormerViews,
    ) -> Option<Vec<NodeWork>> {
        let view = self.view.load();
        if view.owner.as_ref() != Some(&self.scheduled_owner) {
            return None;
        }
        Some(view.in_motion(branches, former))
    }

    /// What this node has in motion of each of `branches`, for the owner of the partition. They
    /// stand as the owner's table says if this node follows it, and as `standing` says otherwise.
    /// `None` for a follower without that table, and for a view that was given up.
    fn work_as_asked(
        &self,
        standing: AskedStanding,
        branches: &[NamedBranch],
        former: &FormerViews,
    ) -> Option<Vec<NodeWork>> {
        match standing {
            AskedStanding::Followed => self.work_in_motion(branches, former),
            AskedStanding::Living => self.work_of_living(branches, former),
            AskedStanding::Draining => self.work_of_draining(branches, former),
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a partition's owner looks at its idle branches once per declared expiry scan, \
                  and at a draining branch once more when a node finished the last of it"
    )
)]
impl Runtime {
    /// Drain the branches whose `TTL` has passed, and remove the draining ones that have nothing in
    /// motion any more. A scan, at `now`, looks for both. Between scans, without a `now`, only
    /// draining branches are looked at: those that a node finished, or all of them when a node's
    /// word about one is missing.
    pub(super) async fn expire_branches(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        now: Option<Timestamp>,
    ) {
        let Some(scan) = self.begin_expiry_scan(service, now).await else {
            return;
        };
        let Err(error) = self.settle_expiry_scan(service, now, &scan).await else {
            return;
        };
        // Whatever keeps a node from answering ends with that node, its link or the schedule, and
        // the next scan asks again.
        tracing::debug!(
            domain = service.subject.domain.as_str(),
            parametrizer = service.subject.parametrizer.as_str(),
            error = %format_args!("{error:#}"),
            "the owner of a partition cannot tell yet which of its branches are drained"
        );
        let mut guard = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short owner lock after a scan that a node left unanswered makes the next one ask \
             about every draining branch",
            service.owner.lock().await,
        );
        if let Some(owner) = guard.as_mut() {
            owner.expiry.ask_again();
            // The owner's next decision would show that the node lost the table it had confirmed,
            // but a partition that takes no input decides nothing until its branches expire.
            if let Some(follower) = error
                .current_context()
                .follower_without_table(&service.subject)
            {
                owner.followers.tell_again(follower);
            }
        }
    }

    /// The units that hold rows of the partition `subject`, as the installed schedule places them.
    /// `None` while that cannot be told: a domain that starts has its partitions before its
    /// schedule, and a unit can be without a node.
    fn row_holders(&self, subject: &BranchPartitionSubject) -> Option<RowHolders> {
        let revision = {
            let execution = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short schedule lookup per scan, and one per page of draining branches it may \
                 remove, follows the reorderers a change creates, moves or drops",
                self.inner.executions.get(&subject.domain),
            )?;
            execution.revision.clone()
        };
        RowHolders::scheduled(&revision, subject)
    }

    /// The first of `units` that does not run on this node yet, or has yet to get back the rows it
    /// held before. What it comes back with counts nowhere until then.
    fn holder_without_its_rows(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
    ) -> Option<NodeRef> {
        let first = units.first()?;
        let execution = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short lookup per question about a partition with reorderers reads whether those \
             on this node have their rows back",
            self.inner.executions.get(domain),
        );
        let Some(execution) = execution else {
            return Some(first.node.clone());
        };
        for unit in units {
            let is_back = execution
                .node_tasks
                .get(unit)
                .is_some_and(ScheduledNodeTask::has_its_branches_back);
            if !is_back {
                return Some(unit.node.clone());
            }
        }
        None
    }

    /// Choose the branches a scan looks at. `None` when there is none, or while the nodes cannot
    /// be asked.
    async fn begin_expiry_scan(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        now: Option<Timestamp>,
    ) -> Option<ExpiryScan> {
        let dispatcher = self.inner.remote_dispatcher.load_full()?;
        let row_holders = self.row_holders(&service.subject)?;
        // An owner that rests takes nothing up either: the nodes' words stay for the scan after a
        // move that was given up.
        let mut owner = self.deciding_owner(service).await?;
        // An owner whose followers miss a decision sends them its whole table before it asks them
        // anything.
        if !service.table_is_current(&owner, self) {
            return None;
        }
        let nodes = nodes_with_branch_parts(&dispatcher, &owner, &row_holders)?;
        let mut draining = service.take_finished_branches();
        let asks_anew = owner.expiry.asks_about_every_draining_branch(&nodes);
        if asks_anew {
            draining = owner.draining_branches();
        }
        let quiet = match now {
            Some(now) if owner.activation_grace_elapsed(now) => owner.quiet_branches(now),
            _ => Vec::new(),
        };
        // A node that does not follow this owner can have a table all the same, which the owner
        // told it before it started again. A record there can wait for what that table says, so the
        // node gives it back at once, with a question about no branch if there is none to ask about.
        let greets = asks_anew && nodes.others.iter().any(|asked| !asked.follows);
        if quiet.is_empty() && draining.is_empty() && !greets {
            return None;
        }
        Some(ExpiryScan {
            dispatcher,
            nodes,
            quiet,
            draining,
        })
    }

    async fn settle_expiry_scan(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        now: Option<Timestamp>,
        scan: &ExpiryScan,
    ) -> error_stack::Result<(), BranchWorkError> {
        if scan.draining.is_empty() && scan.quiet.is_empty() {
            self.ask_about(service, scan, Vec::new(), AskedStanding::Living)
                .await?;
            return Ok(());
        }
        // Input can be waiting for a draining branch's key, so those come first.
        let limit = page_limit(&scan.dispatcher);
        for page in branch_pages(limit, &scan.draining) {
            let asked = self
                .ask_about(service, scan, page, AskedStanding::Draining)
                .await?;
            self.remove_drained_branches(service, scan, asked).await?;
        }
        let Some(now) = now else {
            return Ok(());
        };
        for page in branch_pages(limit, &scan.quiet) {
            let asked = self
                .ask_about(service, scan, page, AskedStanding::Living)
                .await?;
            let draining = self.drain_answered_branches(service, now, asked).await?;
            self.remove_drained_branches(service, scan, draining)
                .await?;
        }
        Ok(())
    }

    /// Drain the quiet branches that `asked` shows idle, and let every node hear it. Returns them.
    async fn drain_answered_branches(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        now: Timestamp,
        asked: Vec<AskedBranch>,
    ) -> error_stack::Result<Vec<AskedBranch>, BranchWorkError> {
        let Some(mut installed) = self.deciding_owner(service).await else {
            return Ok(Vec::new());
        };
        let owner = &mut *installed;
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        let (draining, publication) = owner.drain_idle_branches(now, asked);
        let Some(publication) = publication else {
            return Ok(draining);
        };
        let former = self.former_views(service);
        let sent = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the nodes hear once that a branch is draining, before the owner asks them what it \
             still has in motion",
            service.publish_table(owner, Some(&publication), &former, self),
        )
        .await;
        if let Err(error) = sent {
            self.events().report_error(format!(
                "failed to publish draining branches of parametrizer '{}' in domain '{}': {error}",
                owner.subject.parametrizer.as_str(),
                owner.subject.domain.as_str(),
            ));
            // The nodes hear of these branches with the owner's whole table, and are asked then.
            return Err(Report::new(BranchWorkError::Unheard));
        }
        Ok(draining)
    }

    /// Ask once more about draining branches the nodes have `answered` about, and remove those that
    /// are drained.
    async fn remove_drained_branches(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        scan: &ExpiryScan,
        answered: Vec<AskedBranch>,
    ) -> error_stack::Result<(), BranchWorkError> {
        if answered.is_empty() {
            return Ok(());
        }
        let branches = answered.iter().map(|asked| asked.branch.clone()).collect();
        let again = self
            .ask_about(service, scan, branches, AskedStanding::Draining)
            .await?;
        let row_holders = self.row_holders(&service.subject);
        let Some(mut installed) = self.deciding_owner(service).await else {
            return Err(Report::new(BranchWorkError::NotDeciding));
        };
        let owner = &mut *installed;
        // A node that joined or started again since the first round can hold something of a branch
        // that no answer told of, and so can a reorderer that another node runs by now.
        let nodes = row_holders
            .and_then(|holders| nodes_with_branch_parts(&scan.dispatcher, owner, &holders));
        if nodes.as_ref() != Some(&scan.nodes) {
            owner.expiry.ask_again();
            return Ok(());
        }
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        let settled = owner.settle_draining_branches(answered.into_iter().zip(again));
        service.note_finished_branches(&settled.moving);
        if let Some(removal) = settled.removal {
            self.publish_partition_removals(service, owner, removal, BranchEvictionReason::Ttl)
                .await;
        }
        if settled.unheard {
            owner.followers.tell_all_again();
        }
        if !service.table_is_current(owner, self) {
            return Err(Report::new(BranchWorkError::Unheard));
        }
        Ok(())
    }

    /// The owner of `service`, if a scan may decide with it: this node runs the partition with that
    /// service, and no planned move holds a copy of the owner's registry.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each step of an expiry scan takes the owner once, before it reads or \
                      changes the partition's branches"
        )
    )]
    async fn deciding_owner<'service>(
        &self,
        service: &'service ParametrizerPartitionService,
    ) -> Option<InstalledOwner<'service>> {
        match self.partition_owner_readiness(service).await {
            OwnerReadiness::Decides(owner) if self.is_installed(service) => Some(owner),
            OwnerReadiness::Decides(_) | OwnerReadiness::Rests | OwnerReadiness::NotOwner => None,
        }
    }

    /// Whether `service` is the one this node runs its partition with, rather than an earlier one
    /// that still answers the entry points of the revision before.
    fn is_installed(&self, service: &ParametrizerPartitionService) -> bool {
        self.inner
            .parametrizer_partitions
            .get(&partition_key(&service.subject))
            .is_some_and(|installed| installed.generation == service.generation)
    }

    /// Ask every node of the scan, and this one, what it has in motion of `branches`. A node that
    /// does not follow the owner hears with it that each of them has this `standing`.
    async fn ask_about(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        scan: &ExpiryScan,
        branches: Vec<NamedBranch>,
        standing: AskedStanding,
    ) -> error_stack::Result<Vec<AskedBranch>, BranchWorkError> {
        let awaited =
            self.holder_without_its_rows(&service.subject.domain, &scan.nodes.own_row_holders);
        if let Some(holder) = awaited {
            return Err(Report::new(BranchWorkError::RowsAwaited { holder }));
        }
        let references = branches
            .iter()
            .map(NamedBranch::reference)
            .collect::<Vec<_>>();
        let questions = scan.nodes.others.iter().map(|asked| {
            ask_node(
                &scan.dispatcher,
                &service.subject,
                asked,
                standing,
                &references,
            )
        });
        let mut answers = try_join_all(questions).await?;
        answers.push(
            service
                .work_in_motion(&branches, &self.former_views(service))
                .ok_or_else(|| Report::new(BranchWorkError::NoTable))?,
        );
        let mut asked = branches
            .into_iter()
            .map(|branch| AskedBranch {
                branch,
                answers: Vec::with_capacity(answers.len()),
            })
            .collect::<Vec<_>>();
        for node in answers {
            for (asked, answer) in asked.iter_mut().zip(node) {
                asked.answers.push(answer);
            }
        }
        Ok(asked)
    }

    /// Answer the partition's owner what this node has in motion of `branches`, which the owner has
    /// as `standing`, once `row_holders`, the units the owner knows here that start with the rows
    /// they held, have those rows back.
    pub(super) fn answer_branch_work(
        &self,
        peer: &ClusterNodeName,
        subject: &BranchPartitionSubject,
        row_holders: &[NodeUnitRef],
        standing: AskedStanding,
        branches: Vec<BranchReference>,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let service = self
            .branch_partition_service(subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        if &service.scheduled_owner != peer {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        if let Some(holder) = self.holder_without_its_rows(&subject.domain, row_holders) {
            return Err(RemoteOperationFailure::not_ready(
                RemoteOperationSubject::entity(&subject.domain, holder.kind, holder.identifier),
            ));
        }
        let branches = named_branches(subject, branches)?;
        let work = service
            .work_as_asked(standing, &branches, &self.former_views(&service))
            .ok_or_else(|| RemoteOperationFailure::not_ready(subject_failure(subject)))?;
        Ok(BranchOwnershipAnswer::Work {
            reports: work.into_iter().map(report_of).collect(),
        })
    }

    /// Note that a node finished the last it had in motion of `branches`. The owner's next look at
    /// them asks every node, so this alone decides nothing.
    pub(super) fn hear_finished_branches(
        &self,
        subject: &BranchPartitionSubject,
        branches: Vec<BranchReference>,
    ) -> Result<BranchOwnershipAnswer, RemoteOperationFailure> {
        let service = self
            .branch_partition_service(subject)
            .map_err(|_| RemoteOperationFailure::unavailable(subject_failure(subject)))?;
        if !self.serves_branch_partition(subject) {
            return Err(RemoteOperationFailure::rejected(subject_failure(subject)));
        }
        service.note_finished_branches(&named_branches(subject, branches)?);
        Ok(BranchOwnershipAnswer::Reported)
    }

    /// Tell the partition's owner of each draining branch whose last work in motion on this node
    /// ends, for as long as this node follows the partition with `service`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installation starts one reporting task for a followed partition"
        )
    )]
    pub(super) fn start_finished_branch_reports(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let runtime = self.clone();
        let subject = service.subject.clone();
        let owner = service.scheduled_owner.clone();
        let generation = service.generation;
        let finished = service.finished.clone();
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "a followed partition's draining branches are reported once each, when \
                          this node finished the last of them"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                finished.notified().await;
                let branches = match runtime.branch_partition_service(&subject) {
                    Ok(service) if service.generation == generation => {
                        service.take_finished_branches()
                    }
                    // Another service follows the partition here by now, with reports of its own.
                    Ok(_) | Err(_) => break,
                };
                for page in branch_pages(page_limit(&dispatcher), &branches) {
                    let report = BranchOwnershipRequest::Finished {
                        subject: subject.clone(),
                        branches: page.iter().map(NamedBranch::reference).collect(),
                    };
                    report_finished_branches(&dispatcher, &owner, report).await;
                }
            }
        });
        *service.maintenance.lock() = Some(AbortOnDropHandle::new(task));
    }
}

/// The nodes that can hold something of the partition's branches: this one, the others that run a
/// part of the domain's graph or listen for its input, and those that follow the partition without
/// that, as an entry point does whose node knows a later schedule. `None` while one of the second
/// kind is not in the cluster, since nobody can tell then what it holds. A node of the third kind
/// that left took what it held with it.
fn nodes_with_branch_parts(
    dispatcher: &RemoteDispatcher,
    owner: &ParametrizerPartition,
    row_holders: &RowHolders,
) -> Option<AskedNodes> {
    let scheduled = &owner.expiry.scheduled;
    let run = |node: &ClusterNodeName| {
        let incarnation = dispatcher.cluster.live_node_incarnation(node)?;
        Some(NodeRun {
            node: node.clone(),
            incarnation,
            follows: owner.followers.follows(node),
            row_holders: row_holders.on(node),
        })
    };
    let mut others = scheduled.iter().map(run).collect::<Option<Vec<_>>>()?;
    let entries = owner
        .followers
        .nodes()
        .filter(|node| !scheduled.contains(*node));
    others.extend(entries.filter_map(run));
    Some(AskedNodes {
        others,
        own_row_holders: row_holders.on(dispatcher.local_node_id()),
    })
}

/// How many bytes of branch names one command carries: half of what it can, which leaves the rest
/// for what a request or a publication says beside the names.
pub(super) fn page_limit(dispatcher: &RemoteDispatcher) -> u64 {
    PoolClass::Commands.payload_limit(&dispatcher.executor) / 2
}

/// Split `branches` into lists whose names take at most `limit` bytes each. A name longer than that
/// has a list to itself.
pub(super) fn branch_pages(limit: u64, branches: &[NamedBranch]) -> Vec<Vec<NamedBranch>> {
    let mut pages = Vec::new();
    let mut page = Vec::new();
    let mut taken = 0;
    for branch in branches {
        let size = match rkyv::to_bytes::<rkyv::rancor::Error>(&branch.reference()) {
            Ok(encoded) => encoded.len().arch_into(),
            // The request with this name fails to encode too, which ends its page's round.
            Err(_) => limit,
        };
        taken = match size.checked_add(taken) {
            Some(taken) if taken <= limit => taken,
            Some(_) | None => {
                if !page.is_empty() {
                    pages.push(std::mem::take(&mut page));
                }
                size
            }
        };
        page.push(branch.clone());
    }
    if !page.is_empty() {
        pages.push(page);
    }
    pages
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a partition's owner asks each node about a page of idle or draining branches"
    )
)]
async fn ask_node(
    dispatcher: &RemoteDispatcher,
    subject: &BranchPartitionSubject,
    asked: &NodeRun,
    standing: AskedStanding,
    references: &[BranchReference],
) -> error_stack::Result<Vec<NodeWork>, BranchWorkError> {
    let node = &asked.node;
    let question = BranchOwnershipRequest::ReadWork {
        subject: subject.clone(),
        row_holders: asked.row_holders.clone(),
        standing: if asked.follows {
            AskedStanding::Followed
        } else {
            standing
        },
        branches: references.to_vec(),
    };
    let answer = dispatcher
        .request(node, question)
        .await
        .change_context_lazy(|| BranchWorkError::Unanswered { node: node.clone() })?;
    asked.work_told(references.len(), answer)
}

/// Send `report` to `owner` until it answers, whatever the answer is: an owner that refuses it was
/// installed again since, and asks about every draining branch itself. An owner that left the
/// cluster hears it when it returns.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each page of draining branches that finished on a node is reported once"
    )
)]
async fn report_finished_branches(
    dispatcher: &RemoteDispatcher,
    owner: &ClusterNodeName,
    report: BranchOwnershipRequest,
) {
    loop {
        nervix_primitives::task::consume_budget().await;
        let answered = dispatcher
            .retry::<BranchOwnershipRequest>(owner)
            .until_answered(|| dispatcher.request(owner, report.clone()))
            .await;
        match answered {
            Err(error) if RetryEnd::of(&error) == Some(RetryEnd::MemberLeft) => {
                dispatcher.target_returned(owner).await;
            }
            Err(error) => {
                tracing::debug!(
                    %owner,
                    error = %format_args!("{error:#}"),
                    "a partition's owner was not told which draining branches finished here"
                );
                return;
            }
            Ok(_) => return,
        }
    }
}

pub(super) fn named_branches(
    subject: &BranchPartitionSubject,
    branches: Vec<BranchReference>,
) -> Result<Vec<NamedBranch>, RemoteOperationFailure> {
    branches
        .into_iter()
        .map(NamedBranch::from_reference)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| RemoteOperationFailure::rejected(subject_failure(subject)))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "explores the owner's scan against a branch's messages"
    )
)]
mod shuttle_tests;
