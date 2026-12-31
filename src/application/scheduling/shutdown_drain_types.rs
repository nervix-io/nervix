//! Types that track a stopping node's drain budget, quorum, requests, and outcomes.
//!
//! Layer: control plane.
//!
//! - **Owns.** The state types and answer conversions used while draining a stopping node's
//!   scheduled work and releasing its drain cordon.
//! - **Depends on.** Command dispositions, schedule staleness, interconnect drain outcomes, and
//!   shutdown deadlines.
//! - **Must not know.** How moves are planned, published, or sent across the cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, fmt, time::Duration};

use error_stack::Report;
use nervix_interconnect::{RequestError, StoppingNodeUnmoved};
use nervix_models::ClusterNodeName;
use nervix_primitives::time::Instant;
use tracing::{debug, error, info, warn};

use super::super::{
    command_result::{CommandDisposition, CommandResult, LeaderRedirect},
    schedule_planning::SchedulePlanningStale,
    session_service::SessionServiceImpl,
    shutdown::{ShutdownDeadline, ShutdownMoveOutcome, ShutdownPhaseOutcome},
};

/// A drain's retained leadership observation, borrowed at its reporting boundary.
pub(super) struct ShutdownDrainObservation<'a>(pub(super) &'a CommandDisposition);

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
pub(super) struct ShutdownMoveBudget {
    release_grace: Duration,
    pub(super) deadline: ShutdownDeadline,
}

/// The leader's view of the time a stopping node gave it for moving scheduled work. The node's
/// moves have that time as a whole, and each unit's move has what is left of it.
pub(super) struct ShutdownLeaderDrainBudget {
    started: Instant,
    timeout: Duration,
}

/// What a drain of one node came to: the command's result, and why the units it left on the node
/// did not move.
pub(super) struct NodeDrainReport {
    pub(super) result: CommandResult,
    /// Why the units the drain left on the node did not move. It is absent when the drain left
    /// none, and when it ended before it planned any move, as when it could not cordon the node.
    pub(super) unmoved: Option<StoppingNodeUnmoved>,
}

/// Why the units a drain left on its node did not move, gathered unit by unit.
#[derive(Debug, Default)]
pub(super) struct DrainUnmovedUnits(pub(super) Option<StoppingNodeUnmoved>);

impl DrainUnmovedUnits {
    /// Records a unit the drain left on its node for `reason`. A drain that left one unit that
    /// could have moved left units that could have moved, whatever else it left.
    pub(super) fn record(&mut self, reason: StoppingNodeUnmoved) {
        let gathered = match (self.0, reason) {
            (Some(StoppingNodeUnmoved::CouldHaveMoved), _)
            | (_, StoppingNodeUnmoved::CouldHaveMoved) => StoppingNodeUnmoved::CouldHaveMoved,
            (_, StoppingNodeUnmoved::NowhereToMove) => StoppingNodeUnmoved::NowhereToMove,
        };
        self.0 = Some(gathered);
    }

    /// Whether the drain left any unit on its node.
    pub(super) fn any(&self) -> bool {
        self.0.is_some()
    }
}

/// How many more times a drain plans a move again because the nodes eligible to take it changed
/// while it planned the move, as when a peer begins stopping at the same moment.
///
/// During a drain each such change is a member changing its eligibility, so a drain plans again at
/// most once for each member of the membership. A change after that fails the move as before.
#[derive(Debug)]
pub(super) struct DrainEligibilityReplans {
    remaining: usize,
}

impl DrainEligibilityReplans {
    pub(super) fn for_members(members: usize) -> Self {
        Self { remaining: members }
    }

    /// Whether the drain plans again after `error`: only when the eligible nodes changed, and
    /// only while re-plans remain, of which this takes one.
    pub(super) fn take(&mut self, error: &Report<SchedulePlanningStale>) -> bool {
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
    pub(super) fn new(timeout: Duration) -> Self {
        Self {
            started: Instant::now(),
            timeout,
        }
    }

    pub(super) fn unit_handoff_budget(&self) -> Duration {
        self.timeout
            .checked_sub(self.started.elapsed())
            .unwrap_or(Duration::ZERO)
    }
}

impl ShutdownMoveBudget {
    pub(super) fn new(deadline: ShutdownDeadline, release_grace: Duration) -> Self {
        Self {
            release_grace,
            deadline,
        }
    }

    /// What remains of the shutdown timeout, which is nothing once it has passed.
    pub(super) fn remaining(&self) -> Duration {
        self.deadline.remaining()
    }

    /// How long the release of the cordon the node's moves set may wait. While voters that stay
    /// can commit it, that is what remains of the shutdown timeout, or the release grace when less
    /// than that remains. When they cannot, it is the release grace alone, since only voters that
    /// are stopping too could commit the release.
    pub(super) fn cordon_release_bound(&self, quorum: ShutdownReleaseQuorum) -> Duration {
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
pub(super) enum ShutdownOwnershipMove {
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
    pub(super) fn outcome(
        &self,
        local_node_id: &ClusterNodeName,
        timeout: Duration,
    ) -> ShutdownMoveOutcome {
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
    pub(super) fn drain_cordon(&self, operator_cordon_exists: bool) -> ShutdownDrainCordon {
        match self {
            Self::NoReplacement | Self::NotRequested => ShutdownDrainCordon::NeverSet,
            Self::Requested(_) if operator_cordon_exists => ShutdownDrainCordon::Operator,
            Self::Requested(_) => ShutdownDrainCordon::SetByDrain,
        }
    }
}

/// The cordon a stopping node holds once it has moved, or tried to move, its scheduled work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShutdownDrainCordon {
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
pub(super) enum ShutdownReleaseQuorum {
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
    pub(super) fn of(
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
pub(super) enum ShutdownDrainRoute {
    /// No live schedulable node can take the work.
    NoReplacement,
    /// This leader receives the drain request. It is this node itself when this node leads.
    Leader(ClusterNodeName),
}

/// How the leader answered a stopping node's request to move its scheduled work.
#[derive(Debug)]
pub(super) enum ShutdownDrainAnswer {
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
    pub(super) fn could_have_moved(&self) -> bool {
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
    pub(super) fn into_drain_outcome(self, local_node_id: &ClusterNodeName) -> ShutdownMoveOutcome {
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
pub(super) enum ShutdownReleaseAnswer {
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
    pub(super) fn into_cordon_release_outcome(
        self,
        local_node_id: &ClusterNodeName,
    ) -> ShutdownPhaseOutcome {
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
pub(super) struct ShutdownLeaderRequests {
    /// The leader the node's requests last went unanswered by, so that the node logs each leader
    /// that stops answering once rather than at every attempt.
    unanswered: Option<ClusterNodeName>,
    /// The nodes the interconnect found had left the cluster when this node asked them. A node
    /// that stops within one gossip round of advertising that it is terminating can still look
    /// live and not terminating to its peers until their health interval for it ends, so the
    /// stopping node trusts what its own requests found: such a node takes none of its work, is
    /// no voter that stays, and is not asked again.
    pub(super) departed: BTreeSet<ClusterNodeName>,
}

impl ShutdownLeaderRequests {
    /// Records that `leader` did not answer this node's `request` for `error`, and logs it: at
    /// `info` the first time this leader does not answer, at `debug` after that.
    pub(super) fn record_unanswered(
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
