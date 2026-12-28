//! Where each runtime node runs, and every event that moves it.
//!
//! Layer: control plane.
//!
//! - **Owns.** Publishing a domain schedule, cordon and drain, relocation, failover off lost runs,
//!   and the Kafka partition schedule the leader watches.
//! - **Depends on.** The registry to compute a schedule, consensus to publish it, and the ownership
//!   handoff to move state the schedule moves.
//! - **Must not know.** How a scheduled node executes once it is placed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, fmt, time::Duration};

use ahash::HashSet;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    CommandExecution, ConsensusError, DomainChange, DomainMutationLease,
    TransactionScheduleEligibility,
};
use nervix_interconnect::{
    RequestError, StoppingNodeDrainAction, StoppingNodeDrainRequest, StoppingNodeDrainResponse,
    StoppingNodeUnmoved,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, DomainName, DomainPlacement, MoveConclusion,
    NodePlacement, NodeUnitRef, PlacementGroup, QuiesceLevel, ScheduledDomain, ScheduledNode,
    ScheduledUnit, StopCut, StopCutReason, Unit,
};
use nervix_primitives::time::{Instant, sleep};
use tracing::{debug, error, info, warn};

use super::{
    AppError,
    command_result::{CommandDisposition, CommandResult, LeaderRedirect},
    describe_output::format_placement_unit_nodes,
    domain_lifecycle::DomainAlterError,
    model_mutation::{command_error, command_ok, quiesce_level_message},
    ownership_handoff::{
        AssignmentRelocation, DrainMove, MovePlan, MoveWriter, PlannedMoveCommit,
        PlannedOwnershipHandoff, command_origin, format_planned_ownership_move,
        planned_move_change, planned_ownership_moves,
    },
    placement_groups::PlacementGroupIndex,
    schedule_planning::{DomainSchedulePlanningSnapshot, SchedulePlanningStale},
    session_service::SessionServiceImpl,
    shutdown::{ShutdownDeadline, ShutdownMoveOutcome, ShutdownPhaseOutcome},
};
use crate::{
    registry::{ActiveGraph, assign_server_listener_nodes},
    runtime::OwnershipHandoffError,
};

mod domains_elsewhere;
mod settings;
pub use settings::{ReplicaCount, SchedulingSettings};

/// A retained exact-unit component stays put only while every member still agrees on a live owner.
fn common_live_group_primary(
    members: &[NodeUnitRef],
    placement: &DomainPlacement,
    live_nodes: &BTreeSet<ClusterNodeName>,
) -> Option<ClusterNodeName> {
    let units = members
        .iter()
        .map(|member| placement.unit(member))
        .collect::<Option<Vec<_>>>()?;
    let primary = units.first()?.primary_node.as_ref()?;
    if live_nodes.contains(primary)
        && units.iter().all(|unit| {
            unit.primary_node.as_ref() == Some(primary) && unit.assigned_nodes.contains(primary)
        })
    {
        Some(primary.clone())
    } else {
        None
    }
}

/// One unit of a scheduled node, with the placement a move of it rewrites.
struct MovableUnit<'a> {
    node: &'a ScheduledNode,
    placement: &'a mut NodePlacement,
    unit: Unit,
}

/// The least time a stopping node waits for the release of the cordon its own drain set. It is what
/// the release has when the move of the node's work used the whole drain timeout, so a drain that
/// timed out still clears the cordon its request may have set, and all it has when the voters that
/// stay are too few to commit it.

#[derive(Debug, thiserror::Error)]
pub(in crate::application) enum SchedulePublicationError {
    #[cfg(feature = "testing")]
    #[error("injected schedule publication fault for domain '{domain}'")]
    FaultInjected { domain: DomainName },
    #[error("domain '{domain}' does not exist")]
    DomainNotFound { domain: DomainName },
    #[error("domain '{domain}' has invalid schedule planning inputs")]
    InvalidInputs { domain: DomainName },
    #[error("domain '{domain}' has ineligible schedule placement")]
    IneligiblePlacement { domain: DomainName },
    #[error("failed to publish schedule for domain '{domain}'")]
    Replace { domain: DomainName },
    #[error("failed to instantiate runtime schedule for domain '{domain}'")]
    Apply { domain: DomainName },
}

/// A drain's retained leadership observation, borrowed at its reporting boundary.
struct ShutdownDrainObservation<'a>(&'a CommandDisposition);

impl fmt::Display for ShutdownDrainObservation<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            CommandDisposition::NotLeader(LeaderRedirect::UnconfirmedLease { term }) => write!(
                formatter,
                "the leader could not confirm its lease in term {term} and may still lead"
            ),
            CommandDisposition::NotLeader(LeaderRedirect::Leader(location)) => {
                write!(formatter, "leadership moved to node '{}'", location.node)
            }
            CommandDisposition::NotLeader(LeaderRedirect::NoLeader) => {
                formatter.write_str("leadership moved, and no leader is known yet")
            }
            // The caller separately observed that this node stopped leading after the failure.
            _ => formatter.write_str("leadership moved"),
        }
    }
}

/// The time a stopping node's moves have: the shutdown timeout, counted from the end of the node's
/// save, and the grace the release of the cordon its moves set keeps even once that has passed.
struct ShutdownMoveBudget {
    release_grace: Duration,
    deadline: ShutdownDeadline,
}

/// The leader's view of the time a stopping node gave it for moving scheduled work. The node's
/// moves have that time as a whole, and each unit's move has what is left of it.
struct ShutdownLeaderDrainBudget {
    started: Instant,
    timeout: Duration,
}

/// What a drain of one node came to: the command's result, and why the units it left on the node
/// did not move.
struct NodeDrainReport {
    result: CommandResult,
    /// Why the units the drain left on the node did not move. It is absent when the drain left
    /// none, and when it ended before it planned any move, as when it could not cordon the node.
    unmoved: Option<StoppingNodeUnmoved>,
}

/// Why the units a drain left on its node did not move, gathered unit by unit.
#[derive(Debug, Default)]
struct DrainUnmovedUnits(Option<StoppingNodeUnmoved>);

impl DrainUnmovedUnits {
    /// Records a unit the drain left on its node for `reason`. A drain that left one unit that
    /// could have moved left units that could have moved, whatever else it left.
    fn record(&mut self, reason: StoppingNodeUnmoved) {
        let gathered = match (self.0, reason) {
            (Some(StoppingNodeUnmoved::CouldHaveMoved), _)
            | (_, StoppingNodeUnmoved::CouldHaveMoved) => StoppingNodeUnmoved::CouldHaveMoved,
            (_, StoppingNodeUnmoved::NowhereToMove) => StoppingNodeUnmoved::NowhereToMove,
        };
        self.0 = Some(gathered);
    }

    /// Whether the drain left any unit on its node.
    fn any(&self) -> bool {
        self.0.is_some()
    }
}

/// How many more times a drain plans a move again because the nodes eligible to take it changed
/// while it planned the move, as when a peer begins stopping at the same moment.
///
/// During a drain each such change is a member changing its eligibility, so a drain plans again at
/// most once for each member of the membership. A change after that fails the move as before.
#[derive(Debug)]
struct DrainEligibilityReplans {
    remaining: usize,
}

impl DrainEligibilityReplans {
    fn for_members(members: usize) -> Self {
        Self { remaining: members }
    }

    /// Whether the drain plans again after `error`: only when the eligible nodes changed, and
    /// only while re-plans remain, of which this takes one.
    fn take(&mut self, error: &Report<SchedulePlanningStale>) -> bool {
        let SchedulePlanningStale::Eligibility { .. } = error.current_context() else {
            return false;
        };
        let Some(remaining) = self.remaining.checked_sub(1) else {
            return false;
        };
        self.remaining = remaining;
        true
    }
}

impl ShutdownLeaderDrainBudget {
    fn new(timeout: Duration) -> Self {
        Self {
            started: Instant::now(),
            timeout,
        }
    }

    fn unit_handoff_budget(&self) -> Duration {
        self.timeout
            .checked_sub(self.started.elapsed())
            .unwrap_or(Duration::ZERO)
    }
}

impl ShutdownMoveBudget {
    fn new(deadline: ShutdownDeadline, release_grace: Duration) -> Self {
        Self {
            release_grace,
            deadline,
        }
    }

    /// What remains of the shutdown timeout, which is nothing once it has passed.
    fn remaining(&self) -> Duration {
        self.deadline.remaining()
    }

    /// How long the release of the cordon the node's moves set may wait. While voters that stay
    /// can commit it, that is what remains of the shutdown timeout, or the release grace when less
    /// than that remains. When they cannot, it is the release grace alone, since only voters that
    /// are stopping too could commit the release.
    fn cordon_release_bound(&self, quorum: ShutdownReleaseQuorum) -> Duration {
        match quorum {
            ShutdownReleaseQuorum::Staying => self.deadline.remaining().max(self.release_grace),
            ShutdownReleaseQuorum::Leaving => self.release_grace,
        }
    }
}

/// What a stopping node's save left for its moves to do.
pub(in crate::application) enum ShutdownSave {
    /// No live schedulable node besides this one could take its work, so the node saved all of
    /// it, and nothing moves.
    Saved,
    /// Another node can take this node's work. Its units move first, and the node saves what did
    /// not move once the moves end.
    MovesFirst,
}

/// What moving this node's scheduled work to other nodes did.
enum ShutdownOwnershipMove {
    /// No live schedulable node can take the work, so nothing was cordoned or moved.
    NoReplacement,
    /// The shutdown timeout passed before a leader was observed, so the drain was never requested
    /// and nothing was cordoned or moved.
    NotRequested,
    /// The leader was asked to cordon the node and move its scheduled work, and the moves came to
    /// this outcome.
    Requested(ShutdownMoveOutcome),
}

impl ShutdownOwnershipMove {
    /// What the move of the node's scheduled work came to, which it also logs. A move that could
    /// have taken place and did not complete is a disruption of the cluster.
    fn outcome(&self, local_node_id: &ClusterNodeName, timeout: Duration) -> ShutdownMoveOutcome {
        match self {
            Self::NoReplacement | Self::Requested(ShutdownMoveOutcome::NowhereToMove) => {
                info!(
                    node_id = %local_node_id,
                    "no other node can take this node's units, so they stay saved here and a \
                     restart restores them"
                );
                ShutdownMoveOutcome::NowhereToMove
            }
            Self::Requested(ShutdownMoveOutcome::Moved) => {
                info!(
                    node_id = %local_node_id,
                    "every unit of this node moved to another node"
                );
                ShutdownMoveOutcome::Moved
            }
            Self::NotRequested | Self::Requested(ShutdownMoveOutcome::Disrupted) => {
                error!(
                    node_id = %local_node_id,
                    shutdown_timeout = %humantime::format_duration(timeout),
                    "this node's units did not all move before the shutdown timeout passed or \
                     their move failed, so the units left stay saved here and a restart restores \
                     them: a cluster disruption"
                );
                ShutdownMoveOutcome::Disrupted
            }
        }
    }

    /// Which cordon the node is left with after this move, given whether an operator had cordoned
    /// the node before it began stopping.
    fn drain_cordon(&self, operator_cordon_exists: bool) -> ShutdownDrainCordon {
        match self {
            Self::NoReplacement | Self::NotRequested => ShutdownDrainCordon::NeverSet,
            Self::Requested(_) if operator_cordon_exists => ShutdownDrainCordon::Operator,
            Self::Requested(_) => ShutdownDrainCordon::SetByDrain,
        }
    }
}

/// The cordon a stopping node holds once it has moved, or tried to move, its scheduled work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShutdownDrainCordon {
    /// The drain was never requested, so it cordoned nothing.
    NeverSet,
    /// An operator cordoned the node before it began stopping. That cordon outlives the stop.
    Operator,
    /// The requested drain may have cordoned the node, and the stop releases that cordon.
    SetByDrain,
}

/// Whether the release of a stopping node's drain cordon can commit without voters that are
/// stopping too, and so can the move of a unit to a node that stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShutdownReleaseQuorum {
    /// The stopping node and the voters that are live and not terminating form a quorum, so the
    /// release can commit with voters that stay.
    Staying,
    /// Too few voters stay to form that quorum, as when the whole cluster stops together, so the
    /// release commits only while voters that are stopping too still run.
    Leaving,
}

impl ShutdownReleaseQuorum {
    /// Whether `local_node_id` and the voters among `staying_node_ids`, the live nodes whose
    /// incarnations are not terminating, form a quorum of `voters`.
    fn of(
        local_node_id: &ClusterNodeName,
        voters: &BTreeSet<ClusterNodeName>,
        staying_node_ids: &BTreeSet<ClusterNodeName>,
    ) -> Self {
        let mut committing_voters = voters
            .intersection(staying_node_ids)
            .collect::<BTreeSet<_>>();
        if voters.contains(local_node_id) {
            committing_voters.insert(local_node_id);
        }
        let quorum = SessionServiceImpl::raft_quorum_size(voters.len());
        if committing_voters.len() >= quorum {
            Self::Staying
        } else {
            Self::Leaving
        }
    }
}

/// Whether the drain of this node's scheduled work can be requested, and from which leader.
enum ShutdownDrainRoute {
    /// No live schedulable node can take the work.
    NoReplacement,
    /// This leader receives the drain request. It is this node itself when this node leads.
    Leader(ClusterNodeName),
}

/// How the leader answered a stopping node's request to move its scheduled work.
#[derive(Debug)]
enum ShutdownDrainAnswer {
    /// Every unit of the node moved, as the leader's report describes.
    Completed {
        leader: ClusterNodeName,
        report: String,
    },
    /// The leader's drain left units on the stopping node, for `unmoved`. The report names each
    /// unit and why it did not move.
    Unmoved {
        leader: ClusterNodeName,
        report: String,
        unmoved: StoppingNodeUnmoved,
    },
    /// The leader could not drain the node and described why.
    Failed {
        leader: ClusterNodeName,
        report: String,
    },
    /// While the node asked, every node that could have taken its work began stopping or left, so
    /// it stopped asking.
    NoReplacement,
}

impl ShutdownDrainAnswer {
    /// Whether the leader's answer leaves units on the node that it judged could have moved.
    fn could_have_moved(&self) -> bool {
        match self {
            Self::Unmoved {
                unmoved: StoppingNodeUnmoved::CouldHaveMoved,
                ..
            }
            | Self::Failed { .. } => true,
            Self::Completed { .. }
            | Self::Unmoved {
                unmoved: StoppingNodeUnmoved::NowhereToMove,
                ..
            }
            | Self::NoReplacement => false,
        }
    }

    /// Logs how the leader answered the drain of `local_node_id`, and returns what the move of the
    /// node's scheduled work came to.
    fn into_drain_outcome(self, local_node_id: &ClusterNodeName) -> ShutdownMoveOutcome {
        match self {
            Self::Completed { leader, report } => {
                info!(
                    node_id = %local_node_id,
                    leader = %leader,
                    message = report,
                    "drained local node before graceful shutdown"
                );
                ShutdownMoveOutcome::Moved
            }
            Self::Unmoved {
                leader,
                report,
                unmoved: StoppingNodeUnmoved::NowhereToMove,
            } => {
                info!(
                    node_id = %local_node_id,
                    leader = %leader,
                    message = report,
                    "the leader found no other node that can take the units left on this node"
                );
                ShutdownMoveOutcome::NowhereToMove
            }
            Self::Unmoved {
                leader,
                report,
                unmoved: StoppingNodeUnmoved::CouldHaveMoved,
            }
            | Self::Failed { leader, report } => {
                warn!(
                    node_id = %local_node_id,
                    leader = %leader,
                    message = report,
                    "failed to drain local node before graceful shutdown"
                );
                ShutdownMoveOutcome::Disrupted
            }
            Self::NoReplacement => {
                info!(
                    node_id = %local_node_id,
                    "every node that could take this node's units began stopping or left, so it \
                     stopped asking the leader to move them"
                );
                ShutdownMoveOutcome::NowhereToMove
            }
        }
    }
}

/// How the leader answered a stopping node's request to release the cordon its drain set.
#[derive(Debug)]
enum ShutdownReleaseAnswer {
    /// The leader released the cordon.
    Completed {
        leader: ClusterNodeName,
        report: String,
    },
    /// The leader could not release the cordon and described why.
    Failed {
        leader: ClusterNodeName,
        report: String,
    },
}

impl ShutdownReleaseAnswer {
    /// Logs how the leader answered the release of the cordon the drain of `local_node_id` set, and
    /// returns what that release came to.
    fn into_cordon_release_outcome(self, local_node_id: &ClusterNodeName) -> ShutdownPhaseOutcome {
        match self {
            Self::Completed { leader, report } => {
                info!(
                    node_id = %local_node_id,
                    leader = %leader,
                    message = report,
                    "cleared shutdown drain cordon before graceful shutdown"
                );
                ShutdownPhaseOutcome::Completed
            }
            Self::Failed { leader, report } => {
                warn!(
                    node_id = %local_node_id,
                    leader = %leader,
                    message = report,
                    "failed to clear shutdown drain cordon before graceful shutdown"
                );
                ShutdownPhaseOutcome::Abandoned
            }
        }
    }
}

/// What a stopping node's requests to its leaders have shown so far in its shutdown.
#[derive(Debug, Default)]
struct ShutdownLeaderRequests {
    /// The leader the node's requests last went unanswered by, so that the node logs each leader
    /// that stops answering once rather than at every attempt.
    unanswered: Option<ClusterNodeName>,
    /// The nodes the interconnect found had left the cluster when this node asked them. A node
    /// that stops within one gossip round of advertising that it is terminating can still look
    /// live and not terminating to its peers until their health interval for it ends, so the
    /// stopping node trusts what its own requests found: such a node takes none of its work, is
    /// no voter that stays, and is not asked again.
    departed: BTreeSet<ClusterNodeName>,
}

impl ShutdownLeaderRequests {
    /// Records that `leader` did not answer this node's `request` for `error`, and logs it: at
    /// `info` the first time this leader does not answer, at `debug` after that.
    fn record_unanswered(
        &mut self,
        local_node_id: &ClusterNodeName,
        leader: &ClusterNodeName,
        request: &'static str,
        error: &Report<RequestError>,
    ) {
        if let RequestError::TargetLeft { node, .. } = error.current_context() {
            self.departed.insert(node.clone());
        }
        if self.unanswered.as_ref() == Some(leader) {
            debug!(
                node_id = %local_node_id,
                leader = %leader,
                request,
                error = %format_args!("{error:#}"),
                "the leader still did not answer this stopping node's request"
            );
            return;
        }
        info!(
            node_id = %local_node_id,
            leader = %leader,
            request,
            error = %format_args!("{error:#}"),
            "the leader did not answer this stopping node's request, so the node asks the leader \
             it observes next within its shutdown timeout"
        );
        self.unanswered = Some(leader.clone());
    }
}

/// The schedule change one model mutation makes: what the domain is scheduled as now, what it
/// would be scheduled as, how many runtime nodes that move relocates, and the change consensus
/// makes of it.
#[derive(Default)]
pub(in crate::application) struct ScheduleTransition {
    pub(in crate::application) expected_schedule: Option<ScheduledDomain>,
    pub(in crate::application) prepared_schedule: Option<ScheduledDomain>,
    pub(in crate::application) planned_relocations: usize,
    pub(in crate::application) change: Option<DomainChange>,
    pub(in crate::application) planning: Option<DomainSchedulePlanningSnapshot>,
    pub(in crate::application) transaction_eligibility: Option<TransactionScheduleEligibility>,
}

impl SessionServiceImpl {
    pub(in crate::application) async fn publish_domain_schedule(
        &self,
        domain: &DomainName,
        graph: Option<ActiveGraph>,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<usize, SchedulePublicationError> {
        #[cfg(feature = "testing")]
        if self
            .inner
            .runtime
            .take_armed_schedule_publication_fault(domain)
        {
            return Err(Report::new(SchedulePublicationError::FaultInjected {
                domain: domain.clone(),
            }));
        }
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        inputs.state().ok_or_else(|| {
            Report::new(SchedulePublicationError::DomainNotFound {
                domain: domain.clone(),
            })
        })?;
        let planning = self
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        let prepared = planning
            .prepare(&inputs, domain, graph, inputs.scheduled())
            .change_context(SchedulePublicationError::InvalidInputs {
                domain: domain.clone(),
            })?;
        let change = prepared.model_change();
        self.validate_domain_reads(&change.reads).change_context(
            SchedulePublicationError::InvalidInputs {
                domain: domain.clone(),
            },
        )?;
        planning
            .validate_eligibility(self, change.reads.counted_nodes())
            .await
            .change_context(SchedulePublicationError::IneligiblePlacement {
                domain: domain.clone(),
            })?;
        self.inner
            .consensus
            .change_domain_schedule(change, mutation)
            .await
            .change_context(SchedulePublicationError::Replace {
                domain: domain.clone(),
            })?;
        self.apply_current_cluster_state().await.change_context(
            SchedulePublicationError::Apply {
                domain: domain.clone(),
            },
        )?;
        Ok(prepared.relocations)
    }

    #[cfg(test)]
    pub(in crate::application) async fn prepare_domain_schedule(
        &self,
        inputs: nervix_consensus::DomainPlanningInputs,
        graph: Option<ActiveGraph>,
    ) -> error_stack::Result<
        super::schedule_planning::PreparedDomainSchedule,
        crate::registry::RegistryError,
    > {
        let snapshot = self
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        snapshot.prepare(&inputs, inputs.domain(), graph, inputs.scheduled())
    }

    pub(in crate::application) async fn drop_node(
        &self,
        node_id: ClusterNodeName,
    ) -> CommandResult {
        let availability = self.inner.cluster.availability_state().await;
        let Some(identity) = availability.latest_observed_identity(&node_id) else {
            return command_error(format!(
                "cannot identify the current incarnation of raft member '{node_id}'"
            ));
        };
        let membership_nodes = self.inner.consensus.membership_nodes().await;
        let member_at_admission = membership_nodes.contains_key(&node_id);
        self.drop_admitted_node(identity, member_at_admission).await
    }

    pub(in crate::application) async fn drop_admitted_node(
        &self,
        identity: ClusterNodeIdentity,
        member_at_admission: bool,
    ) -> CommandResult {
        let node_id = identity.node_id().clone();
        let membership_nodes = self.inner.consensus.membership_nodes().await;
        let is_current_member = membership_nodes.contains_key(&node_id);
        let gossip = self.inner.cluster.availability_state().await;
        let live_node_ids = gossip
            .live_identities()
            .into_iter()
            .map(|identity| identity.node_id().clone())
            .collect::<BTreeSet<_>>();
        let is_live = live_node_ids.contains(&node_id);
        let is_resuming_applied_removal = member_at_admission && !is_current_member;
        if !is_resuming_applied_removal && is_live {
            return command_error(format!(
                "cannot drop live node '{node_id}'; stop the node before removing it"
            ));
        }

        if is_current_member {
            let voters = self.inner.consensus.membership_voter_ids().await;
            if let Some(message) = Self::drop_node_quorum_error(&node_id, &voters, &live_node_ids) {
                return command_error(message);
            }
        }

        if !is_resuming_applied_removal {
            match self
                .inner
                .consensus_administrator
                .drop_node(&identity, self.inner.cluster.availability_state())
                .await
            {
                Ok(()) => {}
                Err(error) => {
                    return self
                        .consensus_report_response(
                            &error,
                            format!("failed to drop node '{node_id}'"),
                        )
                        .await;
                }
            }
        }

        for (domain, graph) in self.committed_graphs().await {
            let graph = match graph {
                Ok(graph) => graph,
                Err(error) => {
                    return command_error(format!("cannot resolve domain '{domain}': {error:#}"));
                }
            };
            let inputs = self.inner.consensus.domain_planning_inputs(&domain).await;
            let Some(_) = inputs.state() else {
                continue;
            };
            let planning = self
                .capture_domain_schedule_planning_snapshot(&inputs)
                .await;
            let (cluster_nodes, preservable_nodes) = Self::drop_node_schedule_node_sets(
                planning.live_voters(),
                planning.cluster_nodes(),
            );
            #[cfg(feature = "testing")]
            let schedule = graph.schedule_for_domain_with_mode(
                &domain,
                cluster_nodes,
                usize::try_from(self.cluster_parameters().replica_count())
                    .assured("the committed count fits a supported target"),
                inputs.scheduled(),
                self.inner.runtime.scheduler_mode(),
                planning.records(),
            );
            #[cfg(not(feature = "testing"))]
            let schedule = graph.schedule_for_domain(
                &domain,
                cluster_nodes,
                usize::try_from(self.cluster_parameters().replica_count())
                    .assured("the committed count fits a supported target"),
                inputs.scheduled(),
                planning.records(),
            );
            let mut schedule = match schedule {
                Ok(schedule) => schedule,
                Err(error) => {
                    return command_error(format!("cannot resolve domain '{domain}': {error:#}"));
                }
            };
            Self::merge_existing_schedule_data(
                &mut schedule,
                inputs.scheduled(),
                preservable_nodes,
            );
            let change = inputs.placement_change(Some(&schedule));
            if let Err(error) = self.validate_domain_reads(&change.reads) {
                return command_error(format!(
                    "dropped node '{node_id}', but could not replan domain '{}': {error}",
                    domain.as_str()
                ));
            }
            if let Err(error) = planning
                .validate_eligibility(self, change.reads.counted_nodes())
                .await
            {
                return command_error(format!(
                    "dropped node '{node_id}', but could not replan domain '{}': {error}",
                    domain.as_str()
                ));
            }
            if let Err(error) = self
                .inner
                .consensus
                .change_domain_schedule(change, None)
                .await
            {
                return command_error(format!(
                    "dropped node '{node_id}', but failed to republish schedule for domain '{}': \
                     {error}",
                    domain.as_str()
                ));
            }
        }

        if let Err(error) = self.apply_current_cluster_state().await {
            return command_error(format!(
                "dropped node '{node_id}', but the resulting schedules failed to become usable: \
                 {error:#}"
            ));
        }
        if let Err(error) = self.wait_for_authoritative_visibility().await {
            return command_error(format!(
                "dropped node '{node_id}', but authoritative visibility did not complete: {error}"
            ));
        }

        command_ok(format!("dropped node '{node_id}'"))
    }

    fn drop_node_schedule_node_sets<'nodes>(
        live_voters: &'nodes [ClusterNodeName],
        schedulable_nodes: &'nodes [ClusterNodeName],
    ) -> (&'nodes [ClusterNodeName], &'nodes [ClusterNodeName]) {
        (schedulable_nodes, live_voters)
    }

    fn drop_node_quorum_error(
        node_id: &ClusterNodeName,
        voters: &BTreeSet<ClusterNodeName>,
        live_node_ids: &BTreeSet<ClusterNodeName>,
    ) -> Option<String> {
        if voters.is_empty() {
            return None;
        }

        let live_voters = voters
            .iter()
            .filter(|voter| live_node_ids.contains(*voter))
            .count();
        let required_voters = Self::raft_quorum_size(voters.len());
        if live_voters >= required_voters {
            return None;
        }

        Some(format!(
            "cannot drop node '{node_id}' because raft quorum is unavailable: {live_voters} live \
             voter(s), {required_voters} required from current voters [{}]. Start enough existing \
             voters or restore the StatefulSet before changing membership",
            voters.iter().cloned().collect::<Vec<_>>().join(",")
        ))
    }

    fn raft_quorum_size(voter_count: usize) -> usize {
        voter_count / 2 + 1
    }

    pub(in crate::application) async fn set_node_cordoned(
        &self,
        node_id: ClusterNodeName,
        cordoned: bool,
    ) -> CommandResult {
        let membership = self.inner.consensus.membership_nodes().await;
        if !membership.contains_key(&node_id) {
            return command_error(format!("node '{node_id}' is not a raft member"));
        }

        if let Err(error) = self
            .inner
            .consensus
            .set_node_cordoned(node_id.clone(), cordoned)
            .await
        {
            let action = if cordoned { "cordon" } else { "uncordon" };
            return self
                .consensus_report_response(&error, format!("failed to {action} node '{node_id}'"))
                .await;
        }

        let action = if cordoned { "cordoned" } else { "uncordoned" };
        match self.wait_for_authoritative_visibility().await {
            Ok(()) => command_ok(format!("{action} node '{node_id}'")),
            Err(error) => command_error(format!(
                "{action} node '{node_id}', but authoritative visibility did not complete: {error}"
            )),
        }
    }

    pub(in crate::application) async fn drain_node(
        &self,
        node_id: ClusterNodeName,
        execution: Option<&CommandExecution>,
    ) -> CommandResult {
        self.drain_node_with_budget(node_id, execution, None)
            .await
            .result
    }

    /// Cordons `node_id` and moves its scheduled work to other nodes, and reports why the units it
    /// left on the node did not move.
    async fn drain_node_with_budget(
        &self,
        node_id: ClusterNodeName,
        execution: Option<&CommandExecution>,
        shutdown_budget: Option<Duration>,
    ) -> NodeDrainReport {
        let mut unmoved = DrainUnmovedUnits::default();
        let result = self
            .drain_node_units(node_id, execution, shutdown_budget, &mut unmoved)
            .await;
        NodeDrainReport {
            result,
            unmoved: unmoved.0,
        }
    }

    /// The body of [`Self::drain_node_with_budget`], recording in `unmoved` why each unit it leaves
    /// on the node does not move.
    async fn drain_node_units(
        &self,
        node_id: ClusterNodeName,
        execution: Option<&CommandExecution>,
        shutdown_budget: Option<Duration>,
        unmoved: &mut DrainUnmovedUnits,
    ) -> CommandResult {
        let shutdown_budget = shutdown_budget.map(ShutdownLeaderDrainBudget::new);
        let membership = self.inner.consensus.membership_nodes().await;
        if !membership.contains_key(&node_id) {
            return command_error(format!("node '{node_id}' is not a raft member"));
        }

        if let Err(error) = self
            .inner
            .consensus
            .set_node_cordoned(node_id.clone(), true)
            .await
        {
            return self
                .consensus_report_response(
                    &error,
                    format!("failed to cordon node '{node_id}' before drain"),
                )
                .await;
        }

        let mut moved = 0usize;
        let mut outcomes = Vec::new();
        // A drain a new leader resumes answers with the moves its earlier runs made, whichever
        // leader ended them, and plans only what they left on the node.
        if let Some(execution) = execution {
            for ended in self.ended_moves_of(&execution.reference).await {
                if ended.conclusion != MoveConclusion::Switched {
                    continue;
                }
                for unit in &ended.units {
                    moved = moved
                        .checked_add(1)
                        .assured("the moves counted here are schedule entries held in memory");
                    let destination = match &unit.node {
                        Some(node) => node.as_str(),
                        None => "-",
                    };
                    outcomes.push(format!(
                        "- kind={} name={}{} to={destination} moved before a leader change",
                        unit.unit.node.kind.as_ref(),
                        unit.unit.node.identifier.as_str(),
                        unit.unit.unit.status_field(),
                    ));
                }
            }
        }
        let initial_schedule = self.inner.consensus.current_schedule().await;
        let total = initial_schedule
            .domains
            .values()
            .flat_map(ScheduledDomain::nodes)
            .map(|placed| placed.units_executing_on(&node_id).len())
            .sum::<usize>()
            .checked_add(moved)
            .assured("the units counted here are schedule entries held in memory");
        let mut failed_units = BTreeSet::<(DomainName, String)>::new();
        let mut failed_domains = BTreeSet::<DomainName>::new();
        // Destinations that refused a move because they are terminating, which this drain plans
        // nothing more onto.
        let mut terminating_destinations = BTreeSet::<ClusterNodeName>::new();
        let mut eligibility_replans = DrainEligibilityReplans::for_members(membership.len());
        'drain: loop {
            let mut handled_this_iteration = false;

            for (domain, graph) in self.committed_graphs().await {
                if failed_domains.contains(&domain) {
                    continue;
                }
                let graph = match graph {
                    Ok(graph) => graph,
                    Err(error) => {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={} owner={node_id} failed: {error:#}",
                            domain.as_str()
                        ));
                        continue;
                    }
                };
                let Some(_alter_guard) = self.inner.runtime.try_begin_domain_alter(&domain) else {
                    unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                    failed_domains.insert(domain.clone());
                    outcomes.push(format!(
                        "- domain={} owner={node_id} failed: a model or schedule change is \
                         already in progress",
                        domain.as_str()
                    ));
                    continue;
                };
                let domain_mutation = if let Some(execution) = execution {
                    let acquired = match self
                        .inner
                        .consensus
                        .acquire_command_domain_mutation(
                            execution.reference.clone(),
                            execution
                                .owner()
                                .verified("drain executes only an applying durable command")
                                .clone(),
                            execution
                                .request_digest()
                                .verified("drain executes only an applying durable command"),
                            domain.clone(),
                        )
                        .await
                    {
                        Ok(acquired) => acquired,
                        Err(error) => {
                            return self
                                .consensus_report_response(
                                    &error,
                                    format!(
                                        "failed to acquire drain ownership for domain '{}'",
                                        domain.as_str()
                                    ),
                                )
                                .await;
                        }
                    };
                    Some(
                        acquired
                            .domain_mutation(&domain)
                            .cloned()
                            .verified("a successful command-domain acquisition records its lease"),
                    )
                } else {
                    None
                };
                let inputs = self.inner.consensus.domain_planning_inputs(&domain).await;
                let Some(_) = inputs.state() else {
                    continue;
                };
                let planning = self
                    .capture_domain_schedule_planning_snapshot(&inputs)
                    .await;
                let replacement_nodes = Self::drain_replacement_nodes(
                    planning.cluster_nodes(),
                    &terminating_destinations,
                );
                let live_voter_set = planning
                    .live_voters()
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>();
                let replacement_node_set =
                    replacement_nodes.iter().cloned().collect::<BTreeSet<_>>();
                if replacement_nodes.is_empty() {
                    unmoved.record(StoppingNodeUnmoved::NowhereToMove);
                    failed_domains.insert(domain.clone());
                    outcomes.push(format!(
                        "- domain={} owner={node_id} failed: no live schedulable raft voters \
                         remain",
                        domain.as_str()
                    ));
                    continue;
                }
                #[cfg(feature = "testing")]
                let desired = graph.schedule_for_domain_with_mode(
                    &domain,
                    &replacement_nodes,
                    usize::try_from(self.cluster_parameters().replica_count())
                        .assured("the committed count fits a supported target"),
                    inputs.scheduled(),
                    self.inner.runtime.scheduler_mode(),
                    planning.records(),
                );
                #[cfg(not(feature = "testing"))]
                let desired = graph.schedule_for_domain(
                    &domain,
                    &replacement_nodes,
                    usize::try_from(self.cluster_parameters().replica_count())
                        .assured("the committed count fits a supported target"),
                    inputs.scheduled(),
                    planning.records(),
                );
                let desired = match desired {
                    Ok(desired) => desired,
                    Err(error) => {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={domain} owner={node_id} failed: {error:#}"
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                };
                let Some(current_domain) = inputs.scheduled() else {
                    let change = inputs.placement_change(Some(&desired));
                    if let Err(error) = self.validate_domain_reads(&change.reads) {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={} owner={node_id} failed: {error}",
                            domain.as_str()
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                    if let Err(error) = planning
                        .validate_eligibility(self, change.reads.counted_nodes())
                        .await
                    {
                        if eligibility_replans.take(&error) {
                            outcomes.push(format!(
                                "- domain={domain} owner={node_id}: scheduling eligibility \
                                 changed while it was planned; planning it again"
                            ));
                            handled_this_iteration = true;
                            break;
                        }
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={} owner={node_id} failed: {error}",
                            domain.as_str()
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                    if let Err(error) = self
                        .inner
                        .consensus
                        .change_domain_schedule(change, domain_mutation.as_ref())
                        .await
                    {
                        let message = ConsensusError::report_message(&error);
                        if let ConsensusError::LeadershipLost { .. } = error.current_context() {
                            return self
                                .consensus_error_response(
                                    error.current_context(),
                                    format!(
                                        "failed to publish initial drain schedule for domain \
                                         '{domain}': {message}"
                                    ),
                                )
                                .await;
                        }
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={} owner={node_id} failed: could not publish initial \
                             schedule: {message}",
                            domain.as_str()
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                    if let Err(error) = self
                        .activate_drained_revision(shutdown_budget.as_ref(), None)
                        .await
                    {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={} owner={node_id} failed: could not activate initial \
                             schedule: {error:#}",
                            domain.as_str()
                        ));
                    }
                    handled_this_iteration = true;
                    break;
                };

                let mut next = current_domain.clone();
                let excluded = failed_units
                    .iter()
                    .filter_map(|(failed_domain, label)| {
                        (failed_domain == &domain).then_some(label.clone())
                    })
                    .collect::<BTreeSet<_>>();
                let targets = match UnitTargets::of_graph(
                    &graph,
                    &domain,
                    planning.records(),
                    replacement_node_set.clone(),
                ) {
                    Ok(targets) => targets,
                    Err(error) => {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_domains.insert(domain.clone());
                        outcomes.push(format!(
                            "- domain={domain} owner={node_id} failed: {error:#}"
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                };
                let Some(drain_move) = Self::move_next_scheduled_node_for_drain_excluding(
                    &mut next,
                    &desired,
                    &node_id,
                    &live_voter_set,
                    &targets,
                    &excluded,
                ) else {
                    continue;
                };
                let unit_key = (domain.clone(), drain_move.label.clone());
                self.mark_move_transitions(
                    &domain,
                    Some(current_domain),
                    &mut next,
                    command_origin(domain_mutation.as_ref()),
                )
                .await;
                let planned_moves = planned_ownership_moves(Some(current_domain), Some(&next));
                let change = planned_move_change(&inputs, &next);
                if let Err(error) = self.validate_domain_reads(&change.reads) {
                    unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                    failed_units.insert(unit_key);
                    outcomes.push(format!(
                        "- {} owner={node_id} failed: {error}",
                        drain_move.label
                    ));
                    handled_this_iteration = true;
                    break;
                }
                if let Err(error) = planning
                    .validate_eligibility(self, change.reads.counted_nodes())
                    .await
                {
                    if eligibility_replans.take(&error) {
                        outcomes.push(format!(
                            "- {} owner={node_id}: scheduling eligibility changed while it was \
                             planned; planning it again",
                            drain_move.label
                        ));
                        handled_this_iteration = true;
                        break;
                    }
                    unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                    failed_units.insert(unit_key);
                    outcomes.push(format!(
                        "- {} owner={node_id} failed: {error}",
                        drain_move.label
                    ));
                    handled_this_iteration = true;
                    break;
                }
                let unit_budget = shutdown_budget
                    .as_ref()
                    .map(ShutdownLeaderDrainBudget::unit_handoff_budget);
                if unit_budget == Some(Duration::ZERO) {
                    unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                    outcomes.push(format!(
                        "- {} owner={node_id} failed: the stopping node's drain budget left no \
                         time for another ownership handoff",
                        drain_move.label
                    ));
                    break 'drain;
                }
                let plan = MovePlan {
                    change: &change,
                    writer: MoveWriter::Mutation(domain_mutation.as_ref()),
                };
                let preparation = async {
                    match unit_budget {
                        Some(budget) => {
                            self.begin_shutdown_ownership_handoff(
                                &domain,
                                Some(current_domain),
                                Some(&next),
                                plan,
                                budget,
                            )
                            .await
                        }
                        None => {
                            self.begin_planned_ownership_handoff(
                                &domain,
                                Some(current_domain),
                                Some(&next),
                                plan,
                            )
                            .await
                        }
                    }
                };
                let mut handoff = match preparation.await {
                    Ok(handoff) => handoff,
                    Err(error) => {
                        // The destination's own word is authoritative where this leader's view
                        // still shows it eligible, so the unit is planned onto another node.
                        if let Some(destination) = Self::terminating_destination_refusal(&error) {
                            outcomes.push(format!(
                                "- {} owner={node_id} not moved onto node '{destination}', which \
                                 is terminating; planning it onto another node",
                                drain_move.label
                            ));
                            terminating_destinations.insert(destination);
                            handled_this_iteration = true;
                            break;
                        }
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        failed_units.insert(unit_key);
                        if planned_moves.is_empty() {
                            outcomes.push(format!(
                                "- {} owner={node_id} failed: {error:#}",
                                drain_move.label
                            ));
                        } else {
                            outcomes.extend(planned_moves.iter().map(|moved| {
                                format!(
                                    "- kind={} name={} owner={} failed: {error:#}",
                                    moved.entity.kind.as_ref(),
                                    moved.entity.identifier.as_str(),
                                    moved.former_owner
                                )
                            }));
                        }
                        handled_this_iteration = true;
                        break;
                    }
                };
                if let Err(error) = self
                    .change_schedule_of_planned_move(
                        handoff.as_ref(),
                        change,
                        domain_mutation.as_ref(),
                    )
                    .await
                {
                    let message = ConsensusError::report_message(&error);
                    if let Some(handoff) = handoff.take() {
                        self.abort_planned_ownership_handoff(
                            handoff,
                            None,
                            PlannedMoveCommit::of_failed_write(&error),
                        )
                        .await;
                    }
                    if let ConsensusError::LeadershipLost { .. } = error.current_context() {
                        return self
                            .consensus_error_response(
                                error.current_context(),
                                format!(
                                    "failed to commit drain schedule for domain '{domain}': \
                                     {message}"
                                ),
                            )
                            .await;
                    }
                    unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                    failed_units.insert(unit_key);
                    outcomes.extend(planned_moves.iter().map(|moved| {
                        format!(
                            "- kind={} name={} owner={} failed: schedule commit failed: {message}",
                            moved.entity.kind.as_ref(),
                            moved.entity.identifier.as_str(),
                            moved.former_owner
                        )
                    }));
                    handled_this_iteration = true;
                    break;
                }
                moved = moved
                    .checked_add(planned_moves.len())
                    .assured("the moves counted here are schedule entries held in memory");
                let revision_activation_error = self
                    .activate_drained_revision(shutdown_budget.as_ref(), handoff.as_ref())
                    .await
                    .err();
                let mut handoff_activation_error = None;
                if let Some(handoff) = handoff {
                    debug_assert_eq!(handoff.moves, planned_moves);
                    if let Some(error) = &revision_activation_error {
                        self.hold_planned_ownership_handoff_until_applied(
                            &domain, handoff, error, None,
                        );
                    } else if let Err(error) = self
                        .finish_planned_ownership_handoff(&domain, handoff, None)
                        .await
                    {
                        handoff_activation_error = Some(format!("{error:#}"));
                    }
                }
                let activation_error = match revision_activation_error {
                    Some(error) => Some(format!("{error:#}")),
                    None => handoff_activation_error,
                };
                for ownership_move in &planned_moves {
                    if activation_error.is_none() {
                        outcomes.push(format_planned_ownership_move(ownership_move));
                    } else if let Some(error) = &activation_error {
                        unmoved.record(StoppingNodeUnmoved::CouldHaveMoved);
                        outcomes.push(format!(
                            "- kind={} name={} owner={} failed: destination '{}' did not \
                             activate: {error}",
                            ownership_move.entity.kind.as_ref(),
                            ownership_move.entity.identifier.as_str(),
                            ownership_move.former_owner,
                            ownership_move.destination
                        ));
                    }
                }
                handled_this_iteration = true;
                break;
            }

            if !handled_this_iteration {
                break;
            }
        }

        let level = if total == 0 {
            QuiesceLevel::Dynamic
        } else {
            QuiesceLevel::EntityPause
        };
        let mut message = format!(
            "drained node '{node_id}' (moved {moved} of {total} scheduled graph node(s))\n{}",
            quiesce_level_message(level)
        );
        if !outcomes.is_empty() {
            message.push('\n');
            message.push_str(&outcomes.join("\n"));
        }
        if unmoved.any() {
            command_error(message)
        } else {
            command_ok(message)
        }
    }

    /// Waits for the runtime revision a drain committed to take effect where the drain needs it.
    ///
    /// An operator's drain is a command, so it waits until every live node has prepared the
    /// revision and is ready at it. A stopping node's drain answers within that node's budget
    /// instead. A unit that hands owned state over waits for its hold's participants to prepare
    /// the revision, and a commit that moves no owner waits for nothing. Every other node
    /// completes the revision through its own installation, so a node that prepares slowly cannot
    /// spend the stopping node's budget.
    async fn activate_drained_revision(
        &self,
        shutdown_budget: Option<&ShutdownLeaderDrainBudget>,
        handoff: Option<&PlannedOwnershipHandoff>,
    ) -> error_stack::Result<(), crate::runtime::RuntimeError> {
        match (shutdown_budget, handoff) {
            (None, _) => self.apply_current_cluster_state().await,
            (Some(_), Some(handoff)) => self.wait_for_ownership_handoff_participants(handoff).await,
            (Some(_), None) => Ok(()),
        }
    }

    /// Closes this stopping node's intake and, when no other node can take its work, saves
    /// everything it holds, then reports what its moves are left to do.
    pub(in crate::application) async fn save_local_node_before_moves(&self) -> ShutdownSave {
        // Ingestor admission stops before anything moves. A Kafka poll admitted while an emitter
        // moves could otherwise leave its source acknowledgement waiting on that move.
        self.inner.runtime.close_local_intake();
        let local_node_id = self.inner.consensus.local_node_id().clone();
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_graceful_drain_if_armed(&local_node_id)
            .await;
        if self
            .shutdown_replacement_exists(&local_node_id, &BTreeSet::new())
            .await
        {
            return ShutdownSave::MovesFirst;
        }
        self.save_local_node_for_shutdown().await;
        ShutdownSave::Saved
    }

    /// Moves this stopping node's scheduled work to other nodes within `deadline`, saves what did
    /// not move, and releases the cordon the moves set. Then it tells the nodes that asked for
    /// changes of state rows how far each one came, and reports what the moves came to.
    pub(in crate::application) async fn move_local_node_for_shutdown(
        &self,
        save: ShutdownSave,
        deadline: ShutdownDeadline,
    ) -> ShutdownMoveOutcome {
        let ownership_move = match save {
            ShutdownSave::MovesFirst => self.move_local_units_for_shutdown(deadline).await,
            ShutdownSave::Saved => ShutdownOwnershipMove::NoReplacement,
        };
        // Each unit has moved or is saved here, so none of its rows changes any more.
        self.end_asked_state_changes(deadline).await;
        ownership_move.outcome(self.inner.consensus.local_node_id(), deadline.timeout())
    }

    async fn move_local_units_for_shutdown(
        &self,
        deadline: ShutdownDeadline,
    ) -> ShutdownOwnershipMove {
        let local_node_id = self.inner.consensus.local_node_id().clone();
        info!(
            node_id = %local_node_id,
            shutdown_timeout = %humantime::format_duration(deadline.timeout()),
            "moving this node's units to other nodes within the shutdown timeout"
        );
        let release_grace = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "the cordon release keeps four heartbeats until Desired Placement 06 deletes the \
             shutdown cordon and its release https://app.clickup.com/t/86bd72dnh",
            self.inner.raft_timings.heartbeat_interval() * 4
        );
        let budget = ShutdownMoveBudget::new(deadline, release_grace);
        let operator_cordon_exists = self
            .inner
            .consensus
            .cordoned_node_ids()
            .await
            .contains(&local_node_id);
        let mut requests = ShutdownLeaderRequests::default();
        let ownership_move = self
            .move_local_ownership_for_shutdown(&local_node_id, &budget, &mut requests)
            .await;
        let drain_cordon = ownership_move.drain_cordon(operator_cordon_exists);
        // What did not move is saved here, beside the release of the cordon the moves set, so a
        // consensus write that takes long does not hold the save back.
        let cordon_settlement =
            self.settle_shutdown_drain_cordon(&local_node_id, drain_cordon, &budget, &mut requests);
        let remainder = self.save_local_node_for_shutdown();
        futures_util::future::join(cordon_settlement, remainder).await;
        ownership_move
    }

    /// Saves everything this stopping node holds, and reports what the save cut.
    ///
    /// The node goes on installing the committed state until everything it holds rests, because a
    /// record can wait for an installation: one whose partition moved goes on only once this node
    /// installed the partition's next owner, and one a hold keeps back only once this node runs
    /// what the move committed. An installation would install or restart units while the save stops
    /// this node's executions, so installations end for good before it stops any; terminal
    /// teardown ends the wait of any application that asks for the turn meanwhile.
    async fn save_local_node_for_shutdown(&self) {
        let report = self.save_beside_other_nodes().await;
        for (domain, cuts) in &report.cuts {
            for cut in cuts.list() {
                Self::report_shutdown_cut(domain, &cut);
            }
        }
    }

    /// Logs one cut of a stopping node's save, by the reason the save cut it.
    fn report_shutdown_cut(domain: &DomainName, cut: &StopCut) {
        match cut.kind.reason() {
            StopCutReason::NotSavedYet => warn!(
                domain = domain.as_str(),
                entity_kind = %cut.entity.kind.as_ref(),
                entity = %cut.entity.identifier,
                kind = %cut.kind.as_str(),
                items = cut.items,
                "graceful shutdown cut held work that has no saved form yet"
            ),
            StopCutReason::SessionEnded => warn!(
                domain = domain.as_str(),
                entity_kind = %cut.entity.kind.as_ref(),
                entity = %cut.entity.identifier,
                kind = %cut.kind.as_str(),
                items = cut.items,
                "graceful shutdown ended an ingestor's session and cut the payloads its pause \
                 retained"
            ),
            // A save waits for work in motion. It cuts only what began after its last look: an
            // attempt of a retry whose destination gave no answer in time, or a relay that took a
            // batch as the executions were told to stop.
            StopCutReason::Enforcement => warn!(
                domain = domain.as_str(),
                entity_kind = %cut.entity.kind.as_ref(),
                entity = %cut.entity.identifier,
                kind = %cut.kind.as_str(),
                items = cut.items,
                "graceful shutdown cut work that was still in motion as it saved"
            ),
        }
    }

    /// Leaves an operator's cordon in place, and releases the cordon this stopping node's own
    /// moves may have set within the release bound of `budget`.
    async fn settle_shutdown_drain_cordon(
        &self,
        local_node_id: &ClusterNodeName,
        drain_cordon: ShutdownDrainCordon,
        budget: &ShutdownMoveBudget,
        requests: &mut ShutdownLeaderRequests,
    ) -> ShutdownPhaseOutcome {
        match drain_cordon {
            ShutdownDrainCordon::NeverSet => ShutdownPhaseOutcome::Completed,
            ShutdownDrainCordon::Operator => {
                info!(
                    node_id = %local_node_id,
                    "preserving operator cordon across graceful shutdown"
                );
                ShutdownPhaseOutcome::Completed
            }
            ShutdownDrainCordon::SetByDrain => {
                // The release's bound is judged again while it waits: voters a moment ago still
                // shown as staying may by now have been heard to be stopping too.
                let departed = requests.departed.clone();
                let release = self.clear_shutdown_drain_cordon(local_node_id, requests);
                let bound = self.shutdown_cordon_release_bound(local_node_id, budget, &departed);
                nervix_primitives::select! {
                    outcome = release => outcome,
                    waited = bound => {
                        warn!(
                            node_id = %local_node_id,
                            timeout = ?waited,
                            "timed out clearing shutdown drain cordon"
                        );
                        ShutdownPhaseOutcome::Abandoned
                    }
                }
            }
        }
    }

    /// Resolves once the release of the cordon this node's moves set has waited as long as
    /// `budget` allows, and returns how long that was. The bound depends on whether voters that
    /// stay could commit the release, so it is judged again every tenth of a heartbeat interval,
    /// leaving the `departed` nodes out of the voters that stay.
    async fn shutdown_cordon_release_bound(
        &self,
        local_node_id: &ClusterNodeName,
        budget: &ShutdownMoveBudget,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> Duration {
        let started = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            let quorum = self.shutdown_release_quorum(local_node_id, departed).await;
            let bound = budget.cordon_release_bound(quorum);
            let waited = started.elapsed();
            let Some(left) = bound.checked_sub(waited) else {
                return waited;
            };
            if left.is_zero() {
                return waited;
            }
            let rejudge = nervix_primitives::expect_lint!(
                nervix::hidden_tunable,
                "a stopping node re-judges its cordon release every tenth of a heartbeat until \
                 Desired Placement 06 deletes the release https://app.clickup.com/t/86bd72dnh",
                self.inner.raft_timings.heartbeat_interval() / 10
            );
            nervix_primitives::expect_lint!(nervix::undeclared_timer, "Stopping node re-judges its cordon-release quorum every 25 ms. https://app.clickup.com/t/86bd72dnh", sleep(left.min(rejudge))).await;
        }
    }

    async fn move_local_ownership_for_shutdown(
        &self,
        local_node_id: &ClusterNodeName,
        budget: &ShutdownMoveBudget,
        requests: &mut ShutdownLeaderRequests,
    ) -> ShutdownOwnershipMove {
        let route = self.shutdown_drain_route(local_node_id, &requests.departed);
        let route = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(budget.remaining(), route)
        )
        .await
        {
            Ok(route) => route,
            Err(_) => {
                warn!(
                    node_id = %local_node_id,
                    shutdown_timeout = %humantime::format_duration(budget.deadline.timeout()),
                    "timed out reaching the leader before requesting a graceful shutdown drain"
                );
                return ShutdownOwnershipMove::NotRequested;
            }
        };
        let leader = match route {
            ShutdownDrainRoute::NoReplacement => return ShutdownOwnershipMove::NoReplacement,
            ShutdownDrainRoute::Leader(leader) => leader,
        };
        // A requested drain may cordon the node before it moves anything, so a drain that times out
        // still counts as requested.
        let drain =
            self.request_shutdown_drain(local_node_id, leader, budget.remaining(), requests);
        let answer = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(budget.remaining(), drain)
        )
        .await
        {
            Ok(answer) => answer,
            Err(_) => {
                warn!(
                    node_id = %local_node_id,
                    shutdown_timeout = %humantime::format_duration(budget.deadline.timeout()),
                    "timed out moving scheduled work off the local node before graceful shutdown"
                );
                return ShutdownOwnershipMove::Requested(ShutdownMoveOutcome::Disrupted);
            }
        };
        ShutdownOwnershipMove::Requested(answer.into_drain_outcome(local_node_id))
    }

    /// Whether a schedulable node besides this one could take its work. Answering asks the leader
    /// for nothing.
    async fn shutdown_replacement_exists(
        &self,
        local_node_id: &ClusterNodeName,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> bool {
        let member_runs = self.member_runs().await;
        let drain_targets = member_runs.candidates().collect::<Vec<_>>();
        debug!(
            node_id = %local_node_id,
            drain_targets = ?drain_targets,
            "the schedulable nodes that are neither lost nor terminating, as this stopping node sees \
             them"
        );
        drain_targets
            .into_iter()
            .any(|node_id| node_id != local_node_id && !departed.contains(node_id))
    }

    /// Finds the leader this node's drain is requested from, waiting until one is observed, or
    /// finds that no other node can take the work. Finding it asks the leader for nothing, so the
    /// node is not cordoned whatever route this returns.
    ///
    /// A leader in `departed` left the cluster, so the node waits for the next one instead.
    async fn shutdown_drain_route(
        &self,
        local_node_id: &ClusterNodeName,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> ShutdownDrainRoute {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !self
                .shutdown_replacement_exists(local_node_id, departed)
                .await
            {
                return ShutdownDrainRoute::NoReplacement;
            }
            if let Some(leader) = self.current_shutdown_leader(departed).await {
                return ShutdownDrainRoute::Leader(leader);
            }
            let ask_again = nervix_primitives::expect_lint!(
                nervix::hidden_tunable,
                "a stopping node asks again every tenth of a heartbeat until Desired Placement 06 \
                 deletes its request https://app.clickup.com/t/86bd72dnh",
                self.inner.raft_timings.heartbeat_interval() / 10
            );
            nervix_primitives::expect_lint!(
                nervix::undeclared_timer,
                "Stopping node polls for an observed leader. https://app.clickup.com/t/86bd72dnh",
                sleep(ask_again)
            )
            .await;
        }
    }

    /// The leader this node observes, unless it observes none or the leader it observes is one of
    /// the `departed` nodes.
    async fn current_shutdown_leader(
        &self,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> Option<ClusterNodeName> {
        let leader = self.inner.consensus.current_leader().await?;
        if departed.contains(&leader) {
            return None;
        }
        Some(leader)
    }

    /// Whether this stopping node and the voters that are live and not terminating can commit the
    /// release of its drain cordon, or who takes a unit over.
    async fn shutdown_release_quorum(
        &self,
        local_node_id: &ClusterNodeName,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> ShutdownReleaseQuorum {
        let availability = self.inner.cluster.availability_state().await;
        let mut staying_node_ids = availability.staying_node_ids();
        staying_node_ids.retain(|node_id| !departed.contains(node_id));
        let voters = self.inner.consensus.membership_voter_ids().await;
        ShutdownReleaseQuorum::of(local_node_id, &voters, &staying_node_ids)
    }

    /// Asks `first_leader` to move this stopping node's scheduled work within `budget`, and asks
    /// the leader this node observes next whenever the node asked does not lead, lost its
    /// leadership while draining, or did not answer, as a leader that is stopping too does not.
    /// It stops asking once no other node can take the work. While this node leads, it acts for
    /// itself.
    ///
    /// A leader that loses leadership during a drain preserves committed moves and lets the next
    /// leader plan the remaining ones within the same budget.
    async fn request_shutdown_drain(
        &self,
        local_node_id: &ClusterNodeName,
        first_leader: ClusterNodeName,
        budget: Duration,
        requests: &mut ShutdownLeaderRequests,
    ) -> ShutdownDrainAnswer {
        let mut leader = first_leader;
        let requested_at = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            let remaining = budget
                .checked_sub(requested_at.elapsed())
                .unwrap_or(Duration::ZERO);
            let action = StoppingNodeDrainAction::Drain { budget: remaining };
            match self
                .ask_shutdown_leader(local_node_id, &leader, action)
                .await
            {
                Ok(StoppingNodeDrainResponse::Completed { report }) => {
                    return ShutdownDrainAnswer::Completed { leader, report };
                }
                Ok(StoppingNodeDrainResponse::Unmoved { report, unmoved }) => {
                    let answer = ShutdownDrainAnswer::Unmoved {
                        leader,
                        report,
                        unmoved,
                    };
                    return self
                        .judge_unmoved_at_the_end(local_node_id, answer, &requests.departed)
                        .await;
                }
                Ok(StoppingNodeDrainResponse::Failed { report }) => {
                    let answer = ShutdownDrainAnswer::Failed { leader, report };
                    return self
                        .judge_unmoved_at_the_end(local_node_id, answer, &requests.departed)
                        .await;
                }
                Ok(StoppingNodeDrainResponse::NotLeader) => {
                    let ask_again = nervix_primitives::expect_lint!(
                        nervix::hidden_tunable,
                        "a stopping node asks again every tenth of a heartbeat until Desired Placement \
                         06 deletes its request https://app.clickup.com/t/86bd72dnh",
                        self.inner.raft_timings.heartbeat_interval() / 10
                    );
                    nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-ask after the asked node answered NotLeader. https://app.clickup.com/t/86bd72dnh", sleep(ask_again)).await;
                }
                Err(error) => {
                    requests.record_unanswered(local_node_id, &leader, "drain", &error);
                    nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-ask after the leader did not answer. https://app.clickup.com/t/86bd72dnh", sleep(self.inner.raft_timings.heartbeat_interval())).await;
                }
            }
            leader = match self
                .shutdown_drain_route(local_node_id, &requests.departed)
                .await
            {
                ShutdownDrainRoute::Leader(leader) => leader,
                ShutdownDrainRoute::NoReplacement => return ShutdownDrainAnswer::NoReplacement,
            };
        }
    }

    /// Judges, once the leader has answered, whether the units its drain left on this node could
    /// still have moved. A move can fail toward a node that began stopping, or left, while the
    /// leader attempted it, before any refusal named why; once no other node can take the work,
    /// the units that did not move had nowhere to move. Any other answer is returned as it is.
    async fn judge_unmoved_at_the_end(
        &self,
        local_node_id: &ClusterNodeName,
        answer: ShutdownDrainAnswer,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> ShutdownDrainAnswer {
        if !answer.could_have_moved() {
            return answer;
        }
        if self
            .shutdown_replacement_exists(local_node_id, departed)
            .await
        {
            return answer;
        }
        match answer {
            ShutdownDrainAnswer::Unmoved { leader, report, .. }
            | ShutdownDrainAnswer::Failed { leader, report } => ShutdownDrainAnswer::Unmoved {
                leader,
                report,
                unmoved: StoppingNodeUnmoved::NowhereToMove,
            },
            answer @ (ShutdownDrainAnswer::Completed { .. }
            | ShutdownDrainAnswer::NoReplacement) => answer,
        }
    }

    /// Asks the leader to release the cordon this stopping node's drain set, and asks the leader
    /// this node observes next whenever the node asked does not lead, lost its leadership while
    /// releasing it, or did not answer. Releasing a cordon is idempotent, so asking again is safe
    /// even when an earlier release still commits.
    async fn request_shutdown_cordon_release(
        &self,
        local_node_id: &ClusterNodeName,
        requests: &mut ShutdownLeaderRequests,
    ) -> ShutdownReleaseAnswer {
        let mut leader = self
            .wait_for_shutdown_drain_leader(&requests.departed)
            .await;
        loop {
            nervix_primitives::task::consume_budget().await;
            let action = StoppingNodeDrainAction::ReleaseCordon;
            match self
                .ask_shutdown_leader(local_node_id, &leader, action)
                .await
            {
                Ok(StoppingNodeDrainResponse::Completed { report }) => {
                    return ShutdownReleaseAnswer::Completed { leader, report };
                }
                // A leader answers a release only with its outcome; an answer that describes a
                // drain released nothing.
                Ok(
                    StoppingNodeDrainResponse::Failed { report }
                    | StoppingNodeDrainResponse::Unmoved { report, .. },
                ) => {
                    return ShutdownReleaseAnswer::Failed { leader, report };
                }
                Ok(StoppingNodeDrainResponse::NotLeader) => {
                    let ask_again = nervix_primitives::expect_lint!(
                        nervix::hidden_tunable,
                        "a stopping node asks again every tenth of a heartbeat until Desired Placement \
                         06 deletes its request https://app.clickup.com/t/86bd72dnh",
                        self.inner.raft_timings.heartbeat_interval() / 10
                    );
                    nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-ask after the asked node answered NotLeader. https://app.clickup.com/t/86bd72dnh", sleep(ask_again)).await;
                }
                Err(error) => {
                    requests.record_unanswered(local_node_id, &leader, "cordon release", &error);
                    nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-ask after the leader did not answer. https://app.clickup.com/t/86bd72dnh", sleep(self.inner.raft_timings.heartbeat_interval())).await;
                }
            }
            leader = self
                .wait_for_shutdown_drain_leader(&requests.departed)
                .await;
        }
    }

    /// Asks `leader` once to act on this stopping node's own scheduled work. While this node leads,
    /// it acts for itself. Another leader hears the request over the interconnect, which
    /// authenticates this node by its certificate, so asking needs no user credential.
    async fn ask_shutdown_leader(
        &self,
        local_node_id: &ClusterNodeName,
        leader: &ClusterNodeName,
        action: StoppingNodeDrainAction,
    ) -> Result<StoppingNodeDrainResponse, Report<RequestError>> {
        if leader == local_node_id {
            return Ok(self
                .act_for_stopping_node(local_node_id.clone(), action)
                .await);
        }
        let request = StoppingNodeDrainRequest { action };
        self.inner.interconnect.request(leader, request).await
    }

    /// Waits until this node observes a leader that is not one of the `departed` nodes.
    async fn wait_for_shutdown_drain_leader(
        &self,
        departed: &BTreeSet<ClusterNodeName>,
    ) -> ClusterNodeName {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(leader) = self.current_shutdown_leader(departed).await {
                return leader;
            }
            let ask_again = nervix_primitives::expect_lint!(
                nervix::hidden_tunable,
                "a stopping node asks again every tenth of a heartbeat until Desired Placement 06 \
                 deletes its request https://app.clickup.com/t/86bd72dnh",
                self.inner.raft_timings.heartbeat_interval() / 10
            );
            nervix_primitives::expect_lint!(nervix::undeclared_timer, "Stopping node polls for a leader before releasing its cordon. https://app.clickup.com/t/86bd72dnh", sleep(ask_again)).await;
        }
    }

    async fn clear_shutdown_drain_cordon(
        &self,
        local_node_id: &ClusterNodeName,
        requests: &mut ShutdownLeaderRequests,
    ) -> ShutdownPhaseOutcome {
        let answer = self
            .request_shutdown_cordon_release(local_node_id, requests)
            .await;
        answer.into_cordon_release_outcome(local_node_id)
    }

    /// Answers the requests stopping nodes send about their own scheduled work.
    ///
    /// A request names no node: this node acts for the node whose authenticated connection carried
    /// it. The action runs in a service task of its own, so a drain that has begun finishes, and
    /// releases what it holds, even when the stopping node stops waiting for it.
    pub(super) fn register_stopping_node_drain_handler(&self) -> error_stack::Result<(), AppError> {
        let service = self.clone();
        self.inner
            .interconnect
            .register_handler::<StoppingNodeDrainRequest, _, _>(move |context, request| {
                let service = service.clone();
                let node_id = context.peer_node_id().clone();
                async move {
                    service
                        .answer_stopping_node_drain(node_id, request.action)
                        .await
                }
            })
            .change_context(AppError::RegisterInterconnectRequestHandler)
    }

    async fn answer_stopping_node_drain(
        &self,
        node_id: ClusterNodeName,
        action: StoppingNodeDrainAction,
    ) -> StoppingNodeDrainResponse {
        let service = self.clone();
        let task = self
            .inner
            .service_tasks
            .spawn(async move { service.act_for_stopping_node(node_id, action).await });
        match task.await {
            Ok(Some(response)) => response,
            // A leader that is turning off acts for no stopping node any more, so the node that
            // asked waits for the leader that follows.
            Ok(None) => StoppingNodeDrainResponse::NotLeader,
            Err(error) => StoppingNodeDrainResponse::Failed {
                report: format!("the leader's drain task failed: {error}"),
            },
        }
    }

    /// Acts, as the leader, on what stopping node `node_id` asked about its own scheduled work. A
    /// node that does not lead changes nothing.
    async fn act_for_stopping_node(
        &self,
        node_id: ClusterNodeName,
        action: StoppingNodeDrainAction,
    ) -> StoppingNodeDrainResponse {
        let leader = self.inner.consensus.current_leader().await;
        if leader.as_ref() != Some(self.inner.consensus.local_node_id()) {
            return StoppingNodeDrainResponse::NotLeader;
        }
        match action {
            StoppingNodeDrainAction::Drain { budget } => {
                let NodeDrainReport {
                    result: drained,
                    unmoved,
                } = self
                    .drain_node_with_budget(node_id.clone(), None, Some(budget))
                    .await;
                if drained.succeeded() {
                    return StoppingNodeDrainResponse::Completed {
                        report: drained.message,
                    };
                }
                if drained.is_not_leader()
                    || self.inner.consensus.current_leader().await.as_ref()
                        != Some(self.inner.consensus.local_node_id())
                {
                    return Self::stopping_node_drain_retry_response(&node_id, &drained);
                }
                match unmoved {
                    Some(unmoved) => StoppingNodeDrainResponse::Unmoved {
                        report: drained.message,
                        unmoved,
                    },
                    None => StoppingNodeDrainResponse::Failed {
                        report: drained.message,
                    },
                }
            }
            StoppingNodeDrainAction::ReleaseCordon => {
                #[cfg(feature = "testing")]
                if let Some(delay) = self
                    .inner
                    .runtime
                    .take_shutdown_cordon_release_delay(&node_id)
                {
                    nervix_primitives::declare_timer!(
                        pacing,
                        "Delays the cordon release by the time supplied by the test",
                        sleep(delay)
                    )
                    .await;
                }
                let released = self
                    .inner
                    .consensus
                    .set_node_cordoned(node_id.clone(), false)
                    .await;
                Self::cordon_release_response(&node_id, released)
            }
        }
    }

    /// Reports an interrupted drain before asking the stopping node to observe its leader again.
    fn stopping_node_drain_retry_response(
        node_id: &ClusterNodeName,
        drained: &CommandResult,
    ) -> StoppingNodeDrainResponse {
        let observation = ShutdownDrainObservation(&drained.disposition);
        info!(
            node_id = %node_id,
            report = %drained.message,
            "stopping-node drain interrupted: {observation}; remaining work can be retried at the observed leader"
        );
        StoppingNodeDrainResponse::NotLeader
    }

    /// The answer to stopping node `node_id`'s request to release its drain cordon, from what this
    /// leader's write of the release came to.
    ///
    /// A leader that lost its leadership while it wrote the release answers as a node that does
    /// not lead, so the stopping node asks the leader it observes next. Clearing a cordon is
    /// idempotent, so asking again is safe even when the first write still commits.
    fn cordon_release_response(
        node_id: &ClusterNodeName,
        released: Result<(), Report<ConsensusError>>,
    ) -> StoppingNodeDrainResponse {
        let Err(error) = released else {
            return StoppingNodeDrainResponse::Completed {
                report: format!("uncordoned node '{node_id}'"),
            };
        };
        if let ConsensusError::LeadershipLost { .. } = error.current_context() {
            return StoppingNodeDrainResponse::NotLeader;
        }
        StoppingNodeDrainResponse::Failed {
            report: ConsensusError::report_message(&error),
        }
    }

    #[cfg(test)]
    fn move_next_scheduled_node_for_drain(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
    ) -> Option<DrainMove> {
        Self::move_next_scheduled_node_for_drain_excluding(
            scheduled,
            desired,
            node_id,
            live_nodes,
            targets,
            &BTreeSet::new(),
        )
    }

    /// The nodes a drain may move units onto: the planning snapshot's schedulable nodes `candidates`,
    /// without the nodes that refused a move of this drain because they are terminating.
    fn drain_replacement_nodes(
        candidates: &[ClusterNodeName],
        terminating: &BTreeSet<ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        let mut replacements = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            if !terminating.contains(candidate) {
                replacements.push(candidate.clone());
            }
        }
        replacements
    }

    /// The destination that refused to prepare a move of `error`'s handoff because it is
    /// terminating, when that refusal is what ended the preparation.
    fn terminating_destination_refusal(
        error: &Report<DomainAlterError>,
    ) -> Option<ClusterNodeName> {
        let Some(OwnershipHandoffError::DestinationTerminating { node }) =
            error.downcast_ref::<OwnershipHandoffError>()
        else {
            return None;
        };
        Some(node.clone())
    }

    fn move_next_scheduled_node_for_drain_excluding(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
        // Failed units are keyed by their human-readable label, which is a node id for a single
        // node and a bracketed member list for a placement group, so this stays a string set.
        excluded: &BTreeSet<String>,
    ) -> Option<DrainMove> {
        let mut groups = desired.schedule.placement_groups.iter().collect::<Vec<_>>();
        groups.sort_by(|left, right| {
            left.members
                .first()
                .map(|member| {
                    (
                        member.node.kind.as_ref(),
                        &member.node.identifier,
                        member.unit,
                    )
                })
                .cmp(&right.members.first().map(|member| {
                    (
                        member.node.kind.as_ref(),
                        &member.node.identifier,
                        member.unit,
                    )
                }))
                .then_with(|| left.members.len().cmp(&right.members.len()))
        });
        for group in groups {
            let label = format!(
                "placement group [{}]",
                format_placement_unit_nodes(&group.members)
            );
            if excluded.contains(&label) {
                continue;
            }
            // A planned move keeps the drained node as a replica of what it handed over, so a drain
            // counts only what the node still runs, for a group as for a unit outside one.
            let mut runs_on_drained_node = false;
            for member in &group.members {
                if let Some(placed) = scheduled.node(&member.node)
                    && placed.unit_execution_node(member.unit) == Some(node_id)
                {
                    runs_on_drained_node = true;
                    break;
                }
            }
            if runs_on_drained_node {
                return Self::relocate_placement_group_assignment(
                    scheduled,
                    desired,
                    group,
                    node_id,
                    live_nodes,
                    &targets.of_members(&group.members),
                    AssignmentRelocation::Planned,
                );
            }
        }

        let grouped_members = desired
            .schedule
            .placement_groups
            .iter()
            .flat_map(|group| group.members.iter().cloned())
            .collect::<HashSet<_>>();
        let mut identities = scheduled.schedule.nodes.keys().cloned().collect::<Vec<_>>();
        identities.sort_by(|left, right| {
            left.kind
                .as_ref()
                .cmp(right.kind.as_ref())
                .then_with(|| left.identifier.cmp(&right.identifier))
        });
        for identity in identities {
            let Some(placed) = scheduled.node(&identity) else {
                continue;
            };
            if !desired.schedule.nodes.contains_key(&identity) {
                continue;
            }
            // Each unit the drained node runs moves on its own, in unit order.
            for unit in placed.units_executing_on(node_id) {
                let member = NodeUnitRef::new(identity.clone(), unit);
                if grouped_members.contains(&member) {
                    continue;
                }
                let label = Self::scheduled_unit_label(placed.node, unit);
                if excluded.contains(&label) {
                    continue;
                }
                let Some(desired_unit) = desired.placement.unit(&member) else {
                    continue;
                };
                if desired_unit.assigned_nodes.is_empty()
                    || desired_unit
                        .assigned_nodes
                        .iter()
                        .any(|assigned| assigned == node_id)
                {
                    continue;
                }

                let placement = scheduled
                    .placement
                    .of_mut(&identity)
                    .verified("the unit was read from the placement of this same node");
                let node = scheduled
                    .schedule
                    .nodes
                    .get(&identity)
                    .verified("the identity was read from these same nodes");
                return Self::relocate_scheduled_unit_assignment(
                    MovableUnit {
                        node,
                        placement,
                        unit,
                    },
                    Some(desired_unit),
                    node_id,
                    live_nodes,
                    targets.of_node(&identity),
                    AssignmentRelocation::Planned,
                );
            }
        }
        None
    }

    /// How drain and failover outcomes name one unit of a scheduled node: its kind and name, and
    /// the partition or instance it is when the node has several units.
    fn scheduled_unit_label(node: &ScheduledNode, unit: Unit) -> String {
        format!(
            "{} {}{}",
            node.kind().as_ref(),
            node.identifier.as_str(),
            unit.label_suffix()
        )
    }

    fn relocate_placement_group_assignment(
        current: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        group: &PlacementGroup,
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        target_nodes: &BTreeSet<ClusterNodeName>,
        relocation: AssignmentRelocation,
    ) -> Option<DrainMove> {
        let current_nodes = group
            .members
            .iter()
            .map(|member| current.schedule.nodes.get(&member.node))
            .collect::<Option<Vec<_>>>()?;
        let current_units = group
            .members
            .iter()
            .map(|member| current.placement.unit(member))
            .collect::<Option<Vec<_>>>()?;
        let desired_units = group
            .members
            .iter()
            .map(|member| desired.placement.unit(member))
            .collect::<Option<Vec<_>>>()?;
        let current_primary = current_units.first()?.primary_node.clone();
        let preserved = current_primary
            .as_ref()
            .filter(|primary| {
                *primary != unavailable_node_id
                    && live_nodes.contains(*primary)
                    && current_units.iter().all(|unit| {
                        unit.primary_node.as_ref() == Some(*primary)
                            && unit.assigned_nodes.contains(*primary)
                    })
            })
            .cloned();
        let desired_target = desired
            .placement
            .group_primary(group)
            .filter(|node| target_nodes.contains(*node))
            .cloned()
            .or_else(|| {
                desired_units
                    .iter()
                    .flat_map(|unit| &unit.assigned_nodes)
                    .find(|node| target_nodes.contains(*node))
                    .cloned()
            });
        // Stateless relays have no replicas. They share the primary with stateful members,
        // but must not disqualify a source's existing state replica from promotion.
        let stateful_units = current_nodes
            .iter()
            .zip(&current_units)
            .filter(|(node, _)| node.keeps_replicated_state())
            .map(|(_, unit)| *unit)
            .collect::<Vec<_>>();
        let replicated = if stateful_units.is_empty() {
            &current_units
        } else {
            &stateful_units
        };
        let common_replica = target_nodes
            .iter()
            .find(|candidate| {
                *candidate != unavailable_node_id
                    && replicated
                        .iter()
                        .all(|unit| unit.assigned_nodes.contains(*candidate))
            })
            .cloned();
        let target = match preserved {
            Some(target) => target,
            None => match relocation.preferred_target(desired_target, common_replica) {
                Some(target) => target,
                None => target_nodes.first()?.clone(),
            },
        };
        let primary_changed = current_primary.as_ref() != Some(&target);
        let promoted_replica = (primary_changed
            && replicated
                .iter()
                .all(|unit| unit.assigned_nodes.contains(&target)))
        .then(|| target.clone());
        struct UnitAssignmentUpdate {
            member: NodeUnitRef,
            assigned_nodes: Vec<ClusterNodeName>,
            transition: Option<nervix_models::OwnershipTransition>,
        }
        let mut updates = Vec::with_capacity(group.members.len());
        for (((member, current_node), current_unit), desired_unit) in group
            .members
            .iter()
            .zip(&current_nodes)
            .zip(&current_units)
            .zip(&desired_units)
        {
            let slots = current_unit
                .assigned_nodes
                .len()
                .max(desired_unit.assigned_nodes.len())
                .max(1);
            let assigned_nodes = relocation.ordered_assignment(
                &target,
                unavailable_node_id,
                live_nodes,
                target_nodes,
                slots,
                desired_unit
                    .assigned_nodes
                    .iter()
                    .chain(&current_unit.assigned_nodes)
                    .chain(target_nodes),
            );
            let transition = match current_unit.primary_node.as_ref() {
                Some(former) if former != &target => Some(relocation.ownership_transition(
                    former.clone(),
                    target.clone(),
                    current_node,
                    current_unit.assigned_nodes.contains(&target),
                )),
                _ => None,
            };
            updates.push(UnitAssignmentUpdate {
                member: member.clone(),
                assigned_nodes,
                transition,
            });
        }
        for UnitAssignmentUpdate {
            member,
            assigned_nodes,
            transition,
        } in updates
        {
            let placement = current
                .placement
                .of_mut(&member.node)
                .verified("every group unit was resolved above");
            if let Some(transition) = transition {
                placement
                    .units
                    .get_mut(&member.unit)
                    .verified("the group unit was resolved above")
                    .ownership_transition = Some(transition);
                if relocation.replaces_owner_state() {
                    placement.begin_wasm_unit_state_generation(member.unit);
                }
            }
            placement.place_unit(member.unit, Some(target.clone()), assigned_nodes);
        }

        let fallback_node = if primary_changed && promoted_replica.is_none() {
            Some(target)
        } else {
            None
        };
        Some(DrainMove {
            label: format!(
                "placement group [{}]",
                format_placement_unit_nodes(&group.members)
            ),
            promoted_replica,
            fallback_node,
        })
    }

    /// Moves `movable` off `unavailable_node_id`, towards where `desired_unit` is placed, and
    /// reports the move. A unit not assigned to that node is left alone.
    fn relocate_scheduled_unit_assignment(
        movable: MovableUnit<'_>,
        desired_unit: Option<&ScheduledUnit>,
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        target_nodes: &BTreeSet<ClusterNodeName>,
        relocation: AssignmentRelocation,
    ) -> Option<DrainMove> {
        let MovableUnit {
            node,
            placement,
            unit,
        } = movable;
        let current = placement.unit(unit)?.clone();
        if !current.is_assigned_to(unavailable_node_id) {
            return None;
        }

        let label = Self::scheduled_unit_label(node, unit);
        let current_primary = current.primary_node.clone();
        let preserved_live_primary = if let Some(primary) = current_primary.as_ref() {
            let primary_is_available =
                primary != unavailable_node_id && live_nodes.contains(primary);
            if primary_is_available {
                Some(primary.clone())
            } else {
                None
            }
        } else {
            None
        };

        let mut desired_target = None;
        if let Some(desired_unit) = desired_unit
            && let Some(candidate) = desired_unit.primary_node.as_ref()
        {
            let candidate_is_eligible = target_nodes.contains(candidate);
            if candidate_is_eligible {
                desired_target = Some(candidate.clone());
            }
        }
        if desired_target.is_none()
            && let Some(desired_unit) = desired_unit
        {
            for candidate in &desired_unit.assigned_nodes {
                let candidate_is_eligible = target_nodes.contains(candidate);
                if candidate_is_eligible {
                    desired_target = Some(candidate.clone());
                    break;
                }
            }
        }

        let mut existing_replica = None;
        for candidate in &current.assigned_nodes {
            let candidate_is_available = candidate != unavailable_node_id;
            let candidate_is_target_eligible = target_nodes.contains(candidate);
            if candidate_is_available && candidate_is_target_eligible {
                existing_replica = Some(candidate.clone());
                break;
            }
        }

        let target = if let Some(primary) = preserved_live_primary {
            primary
        } else {
            let preferred_target = relocation.preferred_target(desired_target, existing_replica);
            if let Some(preferred_target) = preferred_target {
                preferred_target
            } else {
                target_nodes.first()?.clone()
            }
        };
        let desired_assigned_nodes = match desired_unit {
            Some(desired_unit) => desired_unit.assigned_nodes.as_slice(),
            None => &[],
        };
        let current_assignment_slots = current.assigned_nodes.len();
        let desired_assignment_slots = desired_assigned_nodes.len();
        let assignment_slots = current_assignment_slots
            .max(desired_assignment_slots)
            .max(1);
        let ordered_candidates = desired_assigned_nodes
            .iter()
            .chain(&current.assigned_nodes)
            .chain(target_nodes);
        let assigned_nodes = relocation.ordered_assignment(
            &target,
            unavailable_node_id,
            live_nodes,
            target_nodes,
            assignment_slots,
            ordered_candidates,
        );
        let primary_changed = current_primary.as_ref() != Some(&target);
        let target_was_already_assigned = current.assigned_nodes.contains(&target);
        let promotes_existing_replica = primary_changed && target_was_already_assigned;
        let promoted_replica = if promotes_existing_replica {
            Some(target.clone())
        } else {
            None
        };
        let mut ownership_transition = None;
        if primary_changed && let Some(former_owner) = current_primary {
            ownership_transition = Some(relocation.ownership_transition(
                former_owner,
                target.clone(),
                node,
                promoted_replica.is_some(),
            ));
        }

        if relocation.replaces_owner_state() && ownership_transition.is_some() {
            placement.begin_wasm_unit_state_generation(unit);
        }
        let scheduled = placement
            .units
            .get_mut(&unit)
            .verified("the unit was read from this same placement above");
        if let Some(ownership_transition) = ownership_transition {
            scheduled.ownership_transition = Some(ownership_transition);
        }
        scheduled.primary_node = Some(target.clone());
        scheduled.assigned_nodes = assigned_nodes;

        let fallback_node = if primary_changed && promoted_replica.is_none() {
            Some(target)
        } else {
            None
        };
        Some(DrainMove {
            label,
            promoted_replica,
            fallback_node,
        })
    }

    pub(in crate::application) fn failover_unavailable_scheduled_nodes(
        scheduled: &mut ScheduledDomain,
        desired: Option<&ScheduledDomain>,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
    ) -> Vec<DrainMove> {
        let mut moves = Vec::new();
        let target_nodes = targets.schedulable();
        if target_nodes.is_empty() {
            return moves;
        }

        let generated_desired = desired.is_none().then(|| {
            let mut generated = scheduled.clone();
            for (identity, placement) in generated.placement.nodes_mut() {
                let node_targets = targets.of_node(identity);
                for unit in placement.units.values_mut() {
                    let replica_slots = unit.assigned_nodes.len().max(1);
                    unit.assigned_nodes =
                        node_targets.iter().take(replica_slots).cloned().collect();
                    unit.primary_node = unit.assigned_nodes.first().cloned();
                }
            }
            generated
        });
        let desired = desired
            .or(generated_desired.as_ref())
            .verified("the generated schedule is built exactly when no desired schedule was given");

        let groups = scheduled.schedule.placement_groups.clone();
        let desired_groups = PlacementGroupIndex::new(&desired.schedule.placement_groups);
        let mut grouped_members = HashSet::default();
        for group in groups {
            grouped_members.extend(group.members.iter().cloned());
            let group_is_scheduled = group
                .members
                .iter()
                .all(|member| scheduled.schedule.nodes.contains_key(&member.node));
            if !group_is_scheduled {
                continue;
            }
            let mut unavailable_assignment = None;
            for member in &group.members {
                let unit = scheduled
                    .placement
                    .unit(member)
                    .verified("the placement group names a scheduled unit");
                unavailable_assignment = unit
                    .assigned_nodes
                    .iter()
                    .find(|node_id| !live_nodes.contains(*node_id))
                    .cloned();
                if unavailable_assignment.is_some() {
                    break;
                }
            }
            let Some(unavailable_assignment) = unavailable_assignment else {
                continue;
            };
            let unavailable_node_id = match scheduled.placement.group_primary(&group) {
                Some(primary) if !live_nodes.contains(primary) => primary.clone(),
                Some(_) | None => unavailable_assignment,
            };
            let desired_group = desired_groups.find(&group.members).unwrap_or(&group);
            if let Some(failover_move) = Self::relocate_placement_group_assignment(
                scheduled,
                desired,
                desired_group,
                &unavailable_node_id,
                live_nodes,
                &targets.of_members(&group.members),
                AssignmentRelocation::Failure,
            ) {
                moves.push(failover_move);
            }
        }

        let ScheduledDomain {
            schedule,
            placement,
        } = scheduled;
        for (identity, node) in &schedule.nodes {
            if !desired.schedule.nodes.contains_key(identity) {
                continue;
            }
            let Some(node_placement) = placement.of_mut(identity) else {
                continue;
            };
            // Each unit fails over on its own: only the units an unavailable node held move.
            let units = node_placement.units.keys().copied().collect::<Vec<_>>();
            for unit in units {
                let member = NodeUnitRef::new(identity.clone(), unit);
                if grouped_members.contains(&member) {
                    continue;
                }
                let unavailable_node_ids = match node_placement.unit(unit) {
                    Some(scheduled) => scheduled
                        .assigned_nodes
                        .iter()
                        .filter(|node_id| !live_nodes.contains(*node_id))
                        .cloned()
                        .collect::<Vec<_>>(),
                    None => Vec::new(),
                };
                let unit_targets = targets.of_node(identity);
                for unavailable_node_id in unavailable_node_ids {
                    if let Some(failover_move) = Self::relocate_scheduled_unit_assignment(
                        MovableUnit {
                            node,
                            placement: &mut *node_placement,
                            unit,
                        },
                        desired.placement.unit(&member),
                        &unavailable_node_id,
                        live_nodes,
                        unit_targets,
                        AssignmentRelocation::Failure,
                    ) {
                        moves.push(failover_move);
                    }
                }
            }
        }

        moves
    }

    pub(in crate::application) fn merge_existing_schedule_data(
        scheduled: &mut ScheduledDomain,
        existing: Option<&ScheduledDomain>,
        live_node_ids: &[ClusterNodeName],
    ) {
        assign_server_listener_nodes(scheduled, live_node_ids);
        let Some(existing) = existing else {
            return;
        };
        let live_node_ids = live_node_ids.iter().cloned().collect::<BTreeSet<_>>();
        let ScheduledDomain {
            schedule,
            placement,
        } = scheduled;

        for (identity, node) in &schedule.nodes {
            let Some(existing_node) = existing.schedule.nodes.get(identity) else {
                continue;
            };
            let Some(rebound) = node.rebinds_wasm_module_of(existing_node) else {
                continue;
            };
            if let Some(node_placement) = placement.of_mut(identity) {
                node_placement
                    .continue_wasm_state_generations_of(existing.placement.of(identity), rebound);
            }
        }

        let mut grouped_members = HashSet::default();
        for group in &schedule.placement_groups {
            let members = &group.members;
            grouped_members.extend(members.iter().cloned());
            let Some(primary) =
                common_live_group_primary(members, &existing.placement, &live_node_ids)
            else {
                continue;
            };
            for member in members {
                let Some(existing_unit) = existing.placement.unit(member) else {
                    continue;
                };
                let Some(desired_unit) = placement.unit_mut(member) else {
                    continue;
                };
                let slots = existing_unit
                    .assigned_nodes
                    .len()
                    .max(desired_unit.assigned_nodes.len())
                    .max(1);
                let mut assigned_nodes = vec![primary.clone()];
                for assigned in existing_unit
                    .assigned_nodes
                    .iter()
                    .chain(&desired_unit.assigned_nodes)
                {
                    if live_node_ids.contains(assigned) && !assigned_nodes.contains(assigned) {
                        assigned_nodes.push(assigned.clone());
                    }
                }
                assigned_nodes.truncate(slots);
                desired_unit.primary_node = Some(primary.clone());
                desired_unit.assigned_nodes = assigned_nodes;
            }
        }

        for (identity, node) in &schedule.nodes {
            if !existing.schedule.nodes.contains_key(identity) {
                continue;
            }
            if Self::scheduled_node_should_follow_desired_assignment(node) {
                continue;
            }
            let Some(node_placement) = placement.of_mut(identity) else {
                continue;
            };
            let existing_placement = existing.placement.of(identity);
            let desired_placement = node_placement.clone();
            for unit in desired_placement.units.keys() {
                if grouped_members.contains(&NodeUnitRef::new(identity.clone(), *unit)) {
                    continue;
                }
                let Some(existing_unit) = existing_placement.unit(*unit) else {
                    continue;
                };
                Self::keep_existing_unit_assignment(
                    MovableUnit {
                        node,
                        placement: &mut *node_placement,
                        unit: *unit,
                    },
                    desired_placement.unit(*unit),
                    existing_unit,
                    &live_node_ids,
                );
            }
        }

        for (identity, node_placement) in placement.nodes_mut() {
            let existing_placement = existing.placement.of(identity);
            for (unit, scheduled) in &mut node_placement.units {
                let Some(existing_unit) = existing_placement.unit(*unit) else {
                    continue;
                };
                if scheduled.primary_node == existing_unit.primary_node {
                    scheduled.ownership_transition = existing_unit.ownership_transition.clone();
                }
            }
        }
    }

    /// Keeps where `existing_unit`, the committed placement of `movable`, already placed it while
    /// every node it is assigned to is live, and otherwise moves it off each unavailable node
    /// towards where `desired_unit` is placed.
    fn keep_existing_unit_assignment(
        movable: MovableUnit<'_>,
        desired_unit: Option<&ScheduledUnit>,
        existing_unit: &ScheduledUnit,
        live_node_ids: &BTreeSet<ClusterNodeName>,
    ) {
        let MovableUnit {
            node,
            placement,
            unit,
        } = movable;
        if existing_unit.assigned_nodes.is_empty() {
            return;
        }
        let existing_primary_node = existing_unit.primary_node.clone();
        let existing_assigned_nodes = existing_unit.assigned_nodes.clone();
        let every_assigned_node_is_live = existing_assigned_nodes
            .iter()
            .all(|node_id| live_node_ids.contains(node_id));
        if every_assigned_node_is_live {
            placement.place_unit(unit, existing_primary_node, existing_assigned_nodes);
            return;
        }

        let target_nodes = match desired_unit {
            Some(desired_unit) => desired_unit
                .assigned_nodes
                .iter()
                .filter(|node_id| live_node_ids.contains(*node_id))
                .cloned()
                .collect::<BTreeSet<_>>(),
            None => BTreeSet::new(),
        };
        let (desired_primary_node, desired_assigned_nodes) = match desired_unit {
            Some(desired_unit) => (
                desired_unit.primary_node.clone(),
                desired_unit.assigned_nodes.clone(),
            ),
            None => (None, Vec::new()),
        };
        let unavailable_nodes = existing_assigned_nodes
            .iter()
            .filter(|node_id| !live_node_ids.contains(*node_id))
            .cloned()
            .collect::<Vec<_>>();
        placement.place_unit(unit, existing_primary_node, existing_assigned_nodes);
        let mut relocated = false;
        for unavailable_node_id in unavailable_nodes {
            if Self::relocate_scheduled_unit_assignment(
                MovableUnit {
                    node,
                    placement: &mut *placement,
                    unit,
                },
                desired_unit,
                &unavailable_node_id,
                live_node_ids,
                &target_nodes,
                AssignmentRelocation::Failure,
            )
            .is_some()
            {
                relocated = true;
            }
        }
        if !relocated {
            placement.place_unit(unit, desired_primary_node, desired_assigned_nodes);
        }
    }

    fn scheduled_node_should_follow_desired_assignment(node: &ScheduledNode) -> bool {
        node.executes_on_every_cluster_node()
    }
}

/// The cluster nodes a unit may move to on a failover or a drain: every schedulable node, narrowed
/// for each runtime node a node rule constrains to the ones its winning requirements admit.
pub(in crate::application) struct UnitTargets {
    schedulable: BTreeSet<ClusterNodeName>,
    constrained: std::collections::BTreeMap<nervix_models::NodeRef, BTreeSet<ClusterNodeName>>,
}

impl UnitTargets {
    /// Targets for a schedule no node rule constrains.
    pub(in crate::application) fn unconstrained(schedulable: BTreeSet<ClusterNodeName>) -> Self {
        Self {
            schedulable,
            constrained: std::collections::BTreeMap::new(),
        }
    }

    /// Targets narrowed by the node rules of `graph`, judged by the committed `records`.
    pub(in crate::application) fn of_graph(
        graph: &crate::registry::ActiveGraph,
        domain: &DomainName,
        records: &std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
        schedulable: BTreeSet<ClusterNodeName>,
    ) -> error_stack::Result<Self, crate::registry::RegistryError> {
        let constrained = graph.node_rule_targets(domain, records, &schedulable)?;
        Ok(Self {
            schedulable,
            constrained,
        })
    }

    pub(in crate::application) fn schedulable(&self) -> &BTreeSet<ClusterNodeName> {
        &self.schedulable
    }

    /// Where a unit of `node` may move.
    pub(in crate::application) fn of_node(
        &self,
        node: &nervix_models::NodeRef,
    ) -> &BTreeSet<ClusterNodeName> {
        match self.constrained.get(node) {
            Some(admitted) => admitted,
            None => &self.schedulable,
        }
    }

    /// Where a hard colocation group may move: the nodes every member may move to.
    pub(in crate::application) fn of_members(
        &self,
        members: &[NodeUnitRef],
    ) -> BTreeSet<ClusterNodeName> {
        let mut targets = self.schedulable.clone();
        for member in members {
            let admitted = self.of_node(&member.node);
            targets.retain(|node| admitted.contains(node));
        }
        targets
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "scheduling_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "scheduling_shutdown_drain_tests.rs"]
mod shutdown_drain_tests;
