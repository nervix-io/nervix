//! `RELOCATE` and `DESCRIBE RELOCATION`.
//!
//! Both statements compute the same plan: the unit of hard groups the statement moves, the owner
//! and replicas each member gets, the quiesce level, the relays a hold would gate, and the
//! preferences the move leaves unsatisfied. `DESCRIBE RELOCATION` returns that plan; `RELOCATE`
//! executes it as one gated handoff and returns it with the executed outcome.
//!
//! Layer: control plane.
//! - **Owns.** Validating relocation owners and destination, staging assignments and coordinating
//!   one atomic handoff for the selected execution units and their hard groups.
//! - **Depends on.** Pure registry selections, committed schedules and ownership coordination.
//! - **Must not know.** Parser internals, record delivery or connector drivers.

use std::collections::BTreeSet;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    ConsensusConflict, ConsensusError, DomainChange, DomainMutationLease, DomainPlanningInputs,
    DomainReadConflict, ScheduleTopologyInputs,
};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, DomainName, DomainPlacement, DomainStatus, Model,
    MoveConclusion, NodeRef, NodeUnitRef, PlacementName, PlacementPolicy, QuiesceLevel, RelayName,
    Relocation, RelocationPreferenceStrategy, ScheduledDomain, ScheduledNode,
};

use super::{
    command_result::CommandResult,
    describe_output::{
        format_millis_duration, format_placement_runtime_node, placement_claim_owner,
    },
    domain_lifecycle::DomainAlterError,
    model_mutation::{command_error, command_ok, quiesce_level_message},
    ownership_handoff::{
        MovePlan, MoveWriter, PlannedMoveCommit, PlannedOwnershipHandoff, command_origin,
        planned_move_change,
    },
    schedule_planning::{DomainSchedulePlanningSnapshot, SchedulePlanningStale},
    session_service::SessionServiceImpl,
};
use crate::registry::{
    ActiveGraph, RelocationCoverage, RelocationMemberReason, RelocationUnit, UnitRuleState,
    ownership_handoff_relays,
};

#[derive(Debug, thiserror::Error)]
enum RelocationError {
    #[error("domain '{domain}' does not exist")]
    DomainNotFound { domain: DomainName },
    #[error("domain '{domain}' is paused by a model alteration")]
    DomainPaused { domain: DomainName },
    #[error("domain '{domain}' has no active schedule")]
    NoActiveSchedule { domain: DomainName },
    #[error("relocation plan failed")]
    Graph,
    #[error("node '{node}' is not a raft member")]
    DestinationNotMember { node: ClusterNodeName },
    #[error("node '{node}' is not a live raft voter")]
    DestinationNotLiveVoter { node: ClusterNodeName },
    #[error("node '{node}' is terminating")]
    DestinationTerminating { node: ClusterNodeName },
    #[error("node '{node}' is cordoned")]
    DestinationCordoned { node: ClusterNodeName },
    #[error("node '{node}' has no committed capacity claim for its live incarnation")]
    DestinationCapabilityUncommitted { node: ClusterNodeName },
    #[error("{kind} '{name}' is not scheduled in domain '{domain}'", kind = .member.kind.as_str(), name = .member.identifier.as_str())]
    MemberNotScheduled { domain: DomainName, member: NodeRef },
    #[error("{kind} '{name}' has no owner in domain '{domain}'", kind = .member.kind.as_str(), name = .member.identifier.as_str())]
    MemberWithoutOwner { domain: DomainName, member: NodeRef },
    #[error("{kind} '{name}' is owned by unavailable node '{owner}'; relocate it after failover reassigns it", kind = .member.kind.as_str(), name = .member.identifier.as_str())]
    MemberOwnerUnavailable {
        member: NodeRef,
        owner: ClusterNodeName,
    },
    #[error("placement '{placement}' does not admit node '{node}' for {kind} '{name}'", kind = .member.kind.as_str(), name = .member.identifier.as_str())]
    DestinationNodeRule {
        placement: PlacementName,
        #[cfg_attr(
            nervix_lint,
            nervix::identity(node, reason = "the relocation destination the rule does not admit")
        )]
        node: ClusterNodeName,
        member: NodeRef,
    },
}

/// One unit member with the assignment the relocation gives it.
struct RelocationPlanMember {
    runtime_unit: NodeUnitRef,
    group: usize,
    strategy: RelocationPreferenceStrategy,
    reason: RelocationMemberReason,
    moves: bool,
    owner: ClusterNodeName,
    replicas: Vec<ClusterNodeName>,
    promoted_replica: bool,
}

/// The plan `DESCRIBE RELOCATION` shows and `RELOCATE` executes.
struct RelocationPlan {
    inputs: DomainPlanningInputs,
    planning: DomainSchedulePlanningSnapshot,
    destination: ClusterNodeName,
    level: QuiesceLevel,
    gated_relays: Vec<RelayName>,
    coverage: Vec<RelocationCoverage>,
    members: Vec<RelocationPlanMember>,
    unsatisfied: Vec<String>,
    /// The schedule to commit, absent when the plan moves nothing.
    schedule: Option<ScheduledDomain>,
}

impl RelocationPlan {
    fn moved_count(&self) -> usize {
        self.members.iter().filter(|member| member.moves).count()
    }

    /// The block both statements print, identical for the same plan.
    fn render(&self) -> String {
        let mut lines = vec![
            format!("relocation onto node '{}'", self.destination),
            quiesce_level_message(self.level),
            format!(
                "gated relays: {}",
                if self.gated_relays.is_empty() {
                    "-".to_string()
                } else {
                    self.gated_relays
                        .iter()
                        .map(|name| name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            ),
        ];
        if !self.coverage.is_empty() {
            lines.push("coverage:".to_string());
            for pair in &self.coverage {
                lines.push(format!(
                    "- {} {} -> {} {} connected={} covered={}",
                    pair.source.kind.as_str(),
                    pair.source.identifier.as_str(),
                    pair.destination.kind.as_str(),
                    pair.destination.identifier.as_str(),
                    if pair.connected { "yes" } else { "no" },
                    pair.covered
                ));
            }
        }
        lines.push("unit:".to_string());
        for member in &self.members {
            {
                let assignment = member;
                let unit_label = member.runtime_unit.unit.status_field();
                let mut line = format!(
                    "- kind={} name={}{unit_label} group={} strategy={} reason={} owner={} \
                     moves={}",
                    member.runtime_unit.node.kind.as_str(),
                    member.runtime_unit.node.identifier.as_str(),
                    member.group,
                    member.strategy.as_ref(),
                    member.reason.as_ref(),
                    assignment.owner,
                    if assignment.moves { "yes" } else { "no" }
                );
                line.push_str(&format!(
                    " replicas={}",
                    format_node_list(&assignment.replicas)
                ));
                if assignment.moves {
                    line.push_str(&format!(
                        " promoted_replica={}",
                        if assignment.promoted_replica {
                            "yes"
                        } else {
                            "no"
                        }
                    ));
                }
                lines.push(line);
            }
        }
        lines.push(format!(
            "unsatisfied preferences: {}",
            self.unsatisfied.len()
        ));
        lines.extend(self.unsatisfied.iter().cloned());
        lines.join("\n")
    }
}

impl SessionServiceImpl {
    pub(super) async fn describe_relocation(
        &self,
        domain: &DomainName,
        relocation: Relocation,
    ) -> CommandResult {
        match self.plan_relocation(domain, &relocation).await {
            Ok(plan) => command_ok(plan.render()),
            Err(error) => command_error(format!("{error:#}")),
        }
    }

    pub(super) async fn relocate(
        &self,
        domain: &DomainName,
        relocation: Relocation,
        mutation: Option<&DomainMutationLease>,
    ) -> CommandResult {
        let Some(_alter_guard) = self.inner.runtime.try_begin_domain_alter(domain) else {
            return command_error(
                DomainAlterError::ConcurrentAlter {
                    domain: domain.clone(),
                }
                .to_string(),
            );
        };

        if let Err(error) = self.apply_current_cluster_state().await {
            return command_error(format!(
                "failed to prepare the current runtime schedule for relocation in domain '{}': \
                 {error:#}",
                domain.as_str()
            ));
        }

        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(result) = self
                .attempt_relocation_once(domain, &relocation, mutation)
                .await
            {
                return result;
            }
        }
    }

    /// Runs one planning, handoff and commit attempt for `RELOCATE`.
    ///
    /// Returns `None` when a counted node's run, eligibility, membership, or unit record changed
    /// between planning and commit so the caller plans again against the updated cluster state.
    /// Ends the command whenever the new plan says the move is impossible, Models or domain
    /// configuration changed, leadership was lost, or the move succeeded.
    async fn attempt_relocation_once(
        &self,
        domain: &DomainName,
        relocation: &Relocation,
        mutation: Option<&DomainMutationLease>,
    ) -> Option<CommandResult> {
        // A command a new leader resumes answers with the moves it already made, whichever leader
        // finished them, and plans again only when none of them switched: a move of its that has
        // not switched is continued by this run when it plans the same move.
        let ended = match command_origin(mutation) {
            Some(origin) => self.ended_moves_of(origin).await,
            None => Vec::new(),
        };
        // A move recorded later for a unit waits for an earlier one to end: a move a run of an
        // earlier command left is ended or finished by the executor, and one this command left
        // that has not switched is this run's to continue or end.
        self.wait_for_domain_moves_to_end(domain, command_origin(mutation))
            .await;
        let plan = match self.plan_relocation(domain, relocation).await {
            Ok(plan) => plan,
            Err(error) => return Some(command_error(format!("{error:#}"))),
        };
        let total = plan.members.len();
        let switched = ended
            .iter()
            .filter(|ended| ended.conclusion == MoveConclusion::Switched)
            .map(|ended| ended.units.len())
            .sum::<usize>();
        if switched > 0 {
            return Some(command_ok(format!(
                "relocated {switched} of {total} execution unit(s) onto node '{}'\n{}",
                plan.destination,
                plan.render()
            )));
        }
        let moved = plan.moved_count();
        let Some(mut planned_schedule) = plan.schedule.clone() else {
            return Some(command_ok(format!(
                "relocated 0 of {total} execution unit(s) onto node '{}'\n{}",
                plan.destination,
                plan.render()
            )));
        };

        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_relocation_publication_if_armed(domain)
            .await;
        self.mark_move_transitions(
            domain,
            plan.inputs.scheduled(),
            &mut planned_schedule,
            command_origin(mutation),
        )
        .await;
        let change = planned_move_change(&plan.inputs, &planned_schedule);
        if let Some(result) = self.validate_relocation_plan(domain, &plan, &change).await {
            return result;
        }
        let mut handoff = if moved > 0 {
            match self
                .begin_planned_ownership_handoff(
                    domain,
                    plan.inputs.scheduled(),
                    Some(&planned_schedule),
                    MovePlan {
                        change: &change,
                        writer: MoveWriter::Mutation(mutation),
                    },
                )
                .await
            {
                Ok(handoff) => handoff,
                Err(error) => {
                    if let Some(refusal) = error.downcast_ref::<ConsensusError>() {
                        if Self::consensus_refusal_allows_replan(refusal) {
                            tracing::debug!(
                                domain = domain.as_str(),
                                destination = %plan.destination,
                                reason = %ConsensusError::report_message(&error),
                                "re-planning relocation after move begin refusal"
                            );
                            return None;
                        }
                        return Some(
                            self.refused_relocation_begin(&plan.destination, domain, &error)
                                .await,
                        );
                    }
                    return Some(command_error(format!("{error:#}")));
                }
            }
        } else {
            None
        };
        if let Err(error) = self
            .commit_relocated_schedule(handoff.as_ref(), change, mutation)
            .await
        {
            let skipped_node =
                Self::skipped_lost_run_conflict(handoff.as_ref(), error.current_context()).cloned();
            if let Some(handoff) = handoff.take() {
                self.abort_planned_ownership_handoff(
                    handoff,
                    None,
                    PlannedMoveCommit::of_failed_write(&error),
                )
                .await;
            }
            if Self::consensus_refusal_allows_replan(error.current_context()) {
                if let Some(skipped_node) = skipped_node
                    && !self
                        .wait_for_skipped_participant_change(&plan.inputs, &skipped_node)
                        .await
                {
                    return Some(
                        self.refused_relocation_commit(&plan.destination, domain, &error)
                            .await,
                    );
                }
                tracing::debug!(
                    domain = domain.as_str(),
                    destination = %plan.destination,
                    reason = %ConsensusError::report_message(&error),
                    "re-planning relocation after schedule commit refusal"
                );
                return None;
            }
            return Some(
                self.refused_relocation_commit(&plan.destination, domain, &error)
                    .await,
            );
        }

        Some(
            self.finish_committed_relocation(domain, &plan, moved, total, handoff)
                .await,
        )
    }

    /// Re-checks committed reads and local run eligibility before beginning a planned move.
    ///
    /// Returns `None` when validation passed, `Some(None)` to trigger a fresh plan, or
    /// `Some(Some(result))` to fail the command immediately.
    async fn validate_relocation_plan(
        &self,
        domain: &DomainName,
        plan: &RelocationPlan,
        change: &DomainChange,
    ) -> Option<Option<CommandResult>> {
        if let Err(error) = self.validate_domain_reads(&change.reads) {
            if Self::stale_planning_allows_replan(error.current_context()) {
                tracing::debug!(
                    domain = domain.as_str(),
                    destination = %plan.destination,
                    reason = %format_args!("{error:#}"),
                    "re-planning relocation after pre-begin read check failed"
                );
                return Some(None);
            }
            return Some(Some(command_error(format!(
                "failed to commit the relocation onto node '{}' for domain '{}': {error}",
                plan.destination,
                domain.as_str()
            ))));
        }
        if let Err(error) = plan
            .planning
            .validate_eligibility(self, change.reads.counted_nodes())
            .await
        {
            if Self::stale_planning_allows_replan(error.current_context()) {
                tracing::debug!(
                    domain = domain.as_str(),
                    destination = %plan.destination,
                    reason = %format_args!("{error:#}"),
                    "re-planning relocation after pre-begin eligibility check failed"
                );
                return Some(None);
            }
            return Some(Some(command_error(format!(
                "failed to commit the relocation onto node '{}' for domain '{}': {error}",
                plan.destination,
                domain.as_str()
            ))));
        }
        None
    }

    /// Activates the committed relocation schedule, completes the ownership handoff, and renders
    /// the command's final answer.
    async fn finish_committed_relocation(
        &self,
        domain: &DomainName,
        plan: &RelocationPlan,
        moved: usize,
        total: usize,
        handoff: Option<PlannedOwnershipHandoff>,
    ) -> CommandResult {
        let mut local_activation_error = self.apply_current_cluster_state().await.err();
        // The hold spans planning through release, which is what the operator waited for.
        let hold_duration = handoff.as_ref().map(|handoff| handoff.started_at.elapsed());
        let mut handoff_activation_error = None;
        let mut reset = Vec::new();
        if let Some(handoff) = handoff {
            // A destination that holds no copy of a moved unit does not apply the move's switch
            // until the move records what became of the unit's state, so the move's activation
            // runs even when that application failed: it records the reset the destination waits
            // for, and the revision is then applied again.
            match self
                .finish_planned_ownership_handoff(domain, handoff, None)
                .await
            {
                Ok(units) => {
                    if local_activation_error.is_some() && !units.is_empty() {
                        local_activation_error = self.apply_current_cluster_state().await.err();
                    }
                    reset = units;
                }
                Err(error) => handoff_activation_error = Some(error),
            }
        }

        let mut message = format!(
            "relocated {moved} of {total} execution unit(s) onto node '{}'\n{}",
            plan.destination,
            plan.render()
        );
        if let Some(hold_duration) = hold_duration {
            message.push_str(&format!(
                "\nhold duration: {}",
                format_millis_duration(
                    u64::try_from(hold_duration.as_millis()).unwrap_or(u64::MAX)
                )
            ));
        }
        for unit in &reset {
            message.push_str(&format!(
                "\nstate reset: {} '{}'{} started on node '{}' without its state, because no copy \
                 of it reached that node",
                unit.node.kind.as_str(),
                unit.node.identifier.as_str(),
                unit.unit.status_field(),
                plan.destination
            ));
        }
        if let Some(error) = local_activation_error {
            return command_error(format!(
                "relocated {moved} execution unit(s) onto node '{}', but failed to activate the \
                 updated schedule for domain '{}': {error:#}",
                plan.destination,
                domain.as_str()
            ));
        }
        if let Some(error) = handoff_activation_error {
            return command_error(format!(
                "relocated {moved} execution unit(s) onto node '{}', but ownership state \
                 activation did not complete for domain '{}': {error:#}",
                plan.destination,
                domain.as_str()
            ));
        }
        command_ok(message)
    }

    /// Whether a pre-begin stale-planning check should cause `RELOCATE` to plan again instead of
    /// failing immediately.
    const fn stale_planning_allows_replan(stale: &SchedulePlanningStale) -> bool {
        match stale {
            SchedulePlanningStale::Read(conflict) => Self::read_conflict_allows_replan(conflict),
            SchedulePlanningStale::Eligibility { .. } => true,
        }
    }

    /// Whether a consensus refusal on a move begin or schedule switch should cause `RELOCATE` to
    /// plan again instead of failing immediately.
    const fn consensus_refusal_allows_replan(error: &ConsensusError) -> bool {
        match error {
            ConsensusError::Conflict(ConsensusConflict::DomainReads { cause }) => {
                Self::read_conflict_allows_replan(cause)
            }
            _ => false,
        }
    }

    /// Whether a `DomainReadConflict` reflects cluster-node or unit-record churn that a fresh
    /// relocation plan should re-evaluate, rather than a change to the domain's Models,
    /// configuration, resources, parameters, or hostnames.
    const fn read_conflict_allows_replan(conflict: &DomainReadConflict) -> bool {
        match conflict {
            DomainReadConflict::Run { .. }
            | DomainReadConflict::Eligibility { .. }
            | DomainReadConflict::Membership { .. }
            | DomainReadConflict::Voters { .. }
            | DomainReadConflict::Unit { .. } => true,
            DomainReadConflict::Domain(_)
            | DomainReadConflict::Resources(_)
            | DomainReadConflict::Schedule(_)
            | DomainReadConflict::Parameters(_)
            | DomainReadConflict::Hostname { .. } => false,
        }
    }

    /// If `error` refused the switch because a gate-only participant that the handoff skipped as
    /// lost did not match consensus's run reading, returns that participant's node name.
    fn skipped_lost_run_conflict<'a>(
        handoff: Option<&PlannedOwnershipHandoff>,
        error: &'a ConsensusError,
    ) -> Option<&'a ClusterNodeName> {
        let ConsensusError::Conflict(ConsensusConflict::DomainReads {
            cause: DomainReadConflict::Run { node, .. },
        }) = error
        else {
            return None;
        };
        let handoff = handoff?;
        handoff
            .skipped_lost_participants()
            .contains(node)
            .then_some(node)
    }

    /// Waits without a timer until consensus changes its topology reading for `skipped_node`,
    /// this node loses leadership, or `skipped_node` reappears or restarts in live gossip.
    ///
    /// Returns `false` if this node is shutting down so the caller stops retrying.
    async fn wait_for_skipped_participant_change(
        &self,
        inputs: &DomainPlanningInputs,
        skipped_node: &ClusterNodeName,
    ) -> bool {
        let planned_state = node_topology_run_state(inputs.topology(), skipped_node);
        let mut placement = self.inner.consensus.subscribe_placement_inputs();
        let mut topology = self.inner.consensus.subscribe_topology();
        let mut live_nodes = self.inner.cluster.subscribe_live_node_states().await;
        let local_node = self.inner.consensus.local_node_id().clone();
        let mut last_live_incarnation = self.inner.cluster.live_node_incarnation(skipped_node);

        loop {
            nervix_primitives::task::consume_budget().await;
            drop(placement.borrow_and_update());
            topology.mark_seen();
            drop(live_nodes.borrow_and_update());

            if self.inner.drain_support_shutdown.is_cancelled() {
                return false;
            }
            let current_topology = self.inner.consensus.schedule_topology();
            if node_topology_run_state(&current_topology, skipped_node) != planned_state {
                return true;
            }
            if topology
                .leader_tenure()
                .is_none_or(|tenure| tenure.leader_id() != &local_node)
            {
                return true;
            }
            let current_live = self.inner.cluster.live_node_incarnation(skipped_node);
            if current_live != last_live_incarnation {
                if current_live.is_some() {
                    return true;
                }
                last_live_incarnation = None;
            }

            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => return false,
                changed = placement.changed() => {
                    if changed.is_err() {
                        return false;
                    }
                }
                changed = topology.changed() => {
                    if !changed {
                        return false;
                    }
                }
                changed = live_nodes.changed() => {
                    if changed.is_err() {
                        return false;
                    }
                }
            }
        }
    }

    /// Answers a relocation whose move begin consensus did not accept, keeping the consensus
    /// refusal reason in the command's message.
    async fn refused_relocation_begin<C: error_stack::Context>(
        &self,
        destination: &ClusterNodeName,
        domain: &DomainName,
        error: &Report<C>,
    ) -> CommandResult {
        let Some(refusal) = error.downcast_ref::<ConsensusError>() else {
            return command_error(format!("{error:#}"));
        };
        let message = format!(
            "failed to commit the relocation onto node '{destination}' for domain '{}': {}",
            domain.as_str(),
            ConsensusError::report_message(error)
        );
        self.consensus_error_response(refusal, message).await
    }

    /// Proposes the relocation's change under the domain mutation the command holds.
    async fn commit_relocated_schedule(
        &self,
        handoff: Option<&PlannedOwnershipHandoff>,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        // A test build can make the leader refuse the commit as a leader whose lease lapsed does,
        // when OpenRaft refuses the write before appending it and names no leader to forward it to,
        // or lose what became of the write, as when its Raft write fails.
        #[cfg(feature = "testing")]
        if let Some(failure) = self
            .inner
            .runtime
            .take_relocation_commit_refusal(change.domain())
        {
            let refusal = match failure {
                crate::fault_injection::relocation_commit::RelocationCommitFailure::LapsedLease => {
                    self.inner.consensus.lapsed_lease_refusal()
                }
                crate::fault_injection::relocation_commit::RelocationCommitFailure::OutcomeLost => {
                    ConsensusError::RaftWrite
                }
            };
            return Err(Report::new(refusal));
        }
        self.change_schedule_of_planned_move(handoff, change, mutation)
            .await
    }

    /// Answers a relocation whose schedule commit consensus did not accept.
    ///
    /// A leader that lost its leadership, or could not confirm it, answers as a node that does not
    /// lead. An admitted relocation therefore stays applying, and repeating its execution reference
    /// recovers it from whatever the refused write did. A leader whose lease lapsed refuses this way
    /// before appending the write, while it still leads. Every other refusal, such as a schedule
    /// that changed since planning, fails the relocation with the consensus owner's reason.
    async fn refused_relocation_commit(
        &self,
        destination: &ClusterNodeName,
        domain: &DomainName,
        error: &Report<ConsensusError>,
    ) -> CommandResult {
        self.consensus_report_response(
            error,
            format!(
                "failed to commit the relocation onto node '{destination}' for domain '{}'",
                domain.as_str()
            ),
        )
        .await
    }

    /// Computes the plan from the currently active graph, placement plan, schedule, and cluster
    /// state. `RELOCATE` recomputes it under the domain alteration lock before executing.
    async fn plan_relocation(
        &self,
        domain: &DomainName,
        relocation: &Relocation,
    ) -> error_stack::Result<RelocationPlan, RelocationError> {
        let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
        let Some(domain_state) = inputs.state() else {
            return Err(Report::new(RelocationError::DomainNotFound {
                domain: domain.clone(),
            }));
        };
        if let DomainStatus::Paused = domain_state.status {
            return Err(Report::new(RelocationError::DomainPaused {
                domain: domain.clone(),
            }));
        }
        let Some(current) = inputs.scheduled() else {
            return Err(Report::new(RelocationError::NoActiveSchedule {
                domain: domain.clone(),
            }));
        };
        if current.schedule.nodes.is_empty() {
            return Err(Report::new(RelocationError::NoActiveSchedule {
                domain: domain.clone(),
            }));
        }
        let graph = self
            .committed_graph(&current.schedule)
            .change_context(RelocationError::Graph)?;
        // An inherited parametrizer's entities have the units its published topology gives them.
        // The captured schedule holds that topology; the registry's graph still awaits it.
        let graph = graph
            .with_scheduled_partition_topology(current)
            .change_context(RelocationError::Graph)?;

        let unit = graph
            .relocation_unit(
                domain,
                &relocation.selection,
                relocation.strategy,
                &relocation.overrides,
            )
            .change_context(RelocationError::Graph)?;

        // Failover reassigns from the same liveness signal, so a relocation must read it the same
        // way or it would plan a handoff from an owner failover is already taking over.
        let planning = self
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        let live_nodes = planning.live_node_ids();
        let terminating_node_ids = planning.terminating_node_ids();
        let schedulable_nodes = planning
            .cluster_nodes()
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();

        let mut owners = Vec::with_capacity(unit.members.len());
        for member in &unit.members {
            owners.push(relocation_member_owner(
                domain,
                &current.placement,
                &member.runtime_unit,
                &live_nodes,
            )?);
        }

        Self::validate_relocation_destination(
            &relocation.destination,
            &inputs,
            &live_nodes,
            terminating_node_ids,
            planning.records(),
        )?;

        let moved = unit
            .members
            .iter()
            .zip(&owners)
            .filter(|(_, owner)| ***owner != relocation.destination)
            .map(|(member, _)| member.runtime_unit.clone())
            .collect::<Vec<_>>();

        let desired = self
            .desired_domain_schedule(
                domain,
                &graph,
                &schedulable_nodes,
                current,
                planning.records(),
            )
            .change_context(RelocationError::Graph)?;
        let targets = super::scheduling::UnitTargets::of_graph(
            &graph,
            domain,
            planning.records(),
            schedulable_nodes.clone(),
        )
        .change_context(RelocationError::Graph)?;
        let planned = (!moved.is_empty()).then(|| {
            planned_relocation_schedule(
                current,
                &desired,
                &relocation.destination,
                &moved,
                usize::try_from(self.cluster_parameters().replica_count())
                    .assured("the committed count fits a supported target"),
                &live_nodes,
                &targets,
            )
        });
        if let Some(planned) = &planned {
            Self::refuse_relocation_breaking_node_rules(
                domain,
                &graph,
                planned,
                &planning,
                &schedulable_nodes,
                &moved,
                &relocation.destination,
            )?;
        }

        let domain_running = matches!(domain_state.status, DomainStatus::Running);
        let level = if planned.is_some() && domain_running {
            QuiesceLevel::EntityPause
        } else {
            QuiesceLevel::Dynamic
        };
        let gated_relays = if let QuiesceLevel::EntityPause = level {
            ownership_handoff_relays(current, &moved)
        } else {
            Vec::new()
        };

        let members = unit
            .members
            .iter()
            .zip(&owners)
            .map(|(member, owner)| {
                let scheduled = planned
                    .as_ref()
                    .unwrap_or(current)
                    .placement
                    .unit(&member.runtime_unit)
                    .verified(
                        "owner validation resolved the exact unit and planning preserves its \
                         identity",
                    );
                let moves = **owner != relocation.destination;
                RelocationPlanMember {
                    runtime_unit: member.runtime_unit.clone(),
                    group: member.group,
                    strategy: member.strategy,
                    reason: member.reason,
                    moves,
                    owner: (*owner).clone(),
                    replicas: scheduled.replica_nodes().into_iter().cloned().collect(),
                    promoted_replica: moves
                        && current
                            .placement
                            .unit(&member.runtime_unit)
                            .is_some_and(|unit| unit.is_assigned_to(&relocation.destination)),
                }
            })
            .collect::<Vec<_>>();

        let unsatisfied = unsatisfied_preference_lines(
            &unit,
            &planned.as_ref().unwrap_or(current).placement,
            &members
                .iter()
                .map(|member| member.runtime_unit.node.clone())
                .collect::<Vec<_>>(),
        );

        Ok(RelocationPlan {
            inputs,
            planning,
            destination: relocation.destination.clone(),
            level,
            gated_relays,
            coverage: unit.coverage,
            members,
            unsatisfied,
            schedule: planned,
        })
    }

    /// Refuses a relocation that would run a moved unit on a node a winning `REQUIRE` rule does
    /// not admit, naming the first such rule, so a relocation never starts a breach of an
    /// accepted node rule.
    fn refuse_relocation_breaking_node_rules(
        domain: &DomainName,
        graph: &ActiveGraph,
        planned: &ScheduledDomain,
        planning: &DomainSchedulePlanningSnapshot,
        schedulable_nodes: &BTreeSet<ClusterNodeName>,
        moved: &[NodeUnitRef],
        destination: &ClusterNodeName,
    ) -> error_stack::Result<(), RelocationError> {
        // The destination is judged as the node each moved unit runs on, whatever the domain's
        // status, so a relocation never stores an assignment its rules refuse.
        let judgement = graph
            .judge_node_rules(
                domain,
                planned,
                planning.records(),
                schedulable_nodes,
                crate::registry::ScheduleActivity::Executing,
            )
            .change_context(RelocationError::Graph)?;
        for unit in moved {
            if let Some(UnitRuleState::Violates(rules)) = judgement.state_of(unit)
                && let Some(placement) = rules.first()
            {
                return Err(Report::new(RelocationError::DestinationNodeRule {
                    placement: placement.clone(),
                    node: destination.clone(),
                    member: unit.node.clone(),
                }));
            }
        }
        Ok(())
    }

    /// The destination must be a cluster node the scheduler could choose for a new assignment.
    fn validate_relocation_destination(
        destination: &ClusterNodeName,
        inputs: &DomainPlanningInputs,
        live_nodes: &BTreeSet<ClusterNodeName>,
        terminating_node_ids: &BTreeSet<ClusterNodeName>,
        records: &std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
    ) -> error_stack::Result<(), RelocationError> {
        if !inputs.topology().members().contains(destination) {
            return Err(Report::new(RelocationError::DestinationNotMember {
                node: destination.clone(),
            }));
        }
        if !inputs.topology().voters().contains(destination) || !live_nodes.contains(destination) {
            return Err(Report::new(RelocationError::DestinationNotLiveVoter {
                node: destination.clone(),
            }));
        }
        if terminating_node_ids.contains(destination) {
            return Err(Report::new(RelocationError::DestinationTerminating {
                node: destination.clone(),
            }));
        }
        if inputs.topology().cordoned().contains(destination) {
            return Err(Report::new(RelocationError::DestinationCordoned {
                node: destination.clone(),
            }));
        }
        if !records.contains_key(destination) {
            return Err(Report::new(
                RelocationError::DestinationCapabilityUncommitted {
                    node: destination.clone(),
                },
            ));
        }
        Ok(())
    }

    /// The assignment the scheduler would choose today, used to fill replica slots the former
    /// owner and existing replicas leave open. `current` is the schedule in force, whose
    /// partition epochs the desired schedule continues.
    fn desired_domain_schedule(
        &self,
        domain: &DomainName,
        graph: &ActiveGraph,
        schedulable_nodes: &BTreeSet<ClusterNodeName>,
        current: &ScheduledDomain,
        records: &std::collections::BTreeMap<ClusterNodeName, nervix_models::CommittedNodeRecord>,
    ) -> error_stack::Result<ScheduledDomain, crate::registry::RegistryError> {
        let cluster_nodes = schedulable_nodes.iter().cloned().collect::<Vec<_>>();
        #[cfg(feature = "testing")]
        {
            graph.schedule_for_domain_with_mode(
                domain,
                &cluster_nodes,
                usize::try_from(self.cluster_parameters().replica_count())
                    .assured("the committed count fits a supported target"),
                Some(current),
                self.inner.runtime.scheduler_mode(),
                records,
            )
        }
        #[cfg(not(feature = "testing"))]
        {
            graph.schedule_for_domain(
                domain,
                &cluster_nodes,
                usize::try_from(self.cluster_parameters().replica_count())
                    .assured("the committed count fits a supported target"),
                Some(current),
                records,
            )
        }
    }
}

/// Rewrites the assignments of every moved member onto the destination, leaving every other
/// runtime node untouched.
fn planned_relocation_schedule(
    current: &ScheduledDomain,
    desired: &ScheduledDomain,
    destination: &ClusterNodeName,
    moved: &[NodeUnitRef],
    replica_count: usize,
    live_nodes: &BTreeSet<ClusterNodeName>,
    targets: &super::scheduling::UnitTargets,
) -> ScheduledDomain {
    let schedulable_nodes = targets.schedulable();
    let mut planned = current.clone();
    let ScheduledDomain {
        schedule,
        placement,
    } = &mut planned;
    for member in moved {
        let Some(node) = schedule.nodes.get(&member.node) else {
            continue;
        };
        let replica_slots = if relay_without_materialized_state(node) {
            0
        } else {
            replica_count
        };
        let unit = placement
            .unit_mut(member)
            .verified("the owner check resolved this exact unit");
        if unit.execution_node() == Some(destination) {
            continue;
        }
        let mut candidates = Vec::new();
        if let Some(former_owner) = unit.execution_node()
            && schedulable_nodes.contains(former_owner)
            && targets.admits_member_replica(&schedule.placement_groups, member, former_owner)
        {
            candidates.push(former_owner.clone());
        }
        candidates.extend(
            unit.replica_nodes()
                .into_iter()
                .filter(|replica| {
                    live_nodes.contains(*replica)
                        && targets.admits_member_replica(
                            &schedule.placement_groups,
                            member,
                            replica,
                        )
                })
                .cloned(),
        );
        if let Some(desired) = desired.placement.unit(member) {
            candidates.extend(
                desired
                    .assigned_nodes
                    .iter()
                    .filter(|node| {
                        schedulable_nodes.contains(*node)
                            && targets.admits_member_replica(
                                &schedule.placement_groups,
                                member,
                                node,
                            )
                    })
                    .cloned(),
            );
        }
        let mut assigned = vec![destination.clone()];
        for candidate in candidates {
            if assigned.len() > replica_slots {
                break;
            }
            if !assigned.contains(&candidate) {
                assigned.push(candidate);
            }
        }
        unit.primary_node = Some(destination.clone());
        unit.assigned_nodes = assigned;
    }
    planned
}

/// Every soft preference touching the unit whose owners after the move disagree with its policy.
fn unsatisfied_preference_lines(
    unit: &RelocationUnit,
    placement: &DomainPlacement,
    context: &[NodeRef],
) -> Vec<String> {
    let mut context = context.to_vec();
    for preference in &unit.preferences {
        for member in [&preference.left, &preference.right] {
            if !context.contains(&member.node) {
                context.push(member.node.clone());
            }
        }
    }
    let mut lines = Vec::new();
    for preference in &unit.preferences {
        let owner = |member: &NodeUnitRef| placement.unit(member)?.execution_node();
        let (Some(left), Some(right)) = (owner(&preference.left), owner(&preference.right)) else {
            continue;
        };
        let unsatisfied = match preference.policy {
            PlacementPolicy::PreferColocation => left != right,
            PlacementPolicy::SuggestSeparation => left == right,
            PlacementPolicy::RequireColocation | PlacementPolicy::Neutral => false,
        };
        if unsatisfied {
            lines.push(format!(
                "- {} {}{} <-> {}{} ({})",
                preference.policy.as_ref().to_lowercase(),
                format_placement_runtime_node(&preference.left.node, &context),
                preference.left.unit.status_field(),
                format_placement_runtime_node(&preference.right.node, &context),
                preference.right.unit.status_field(),
                placement_claim_owner(&preference.winning_rules)
            ));
        }
    }
    lines
}

/// The owner a unit member is relocated away from.
///
/// A member whose owner is unavailable cannot be relocated: there is nothing to drain from a dead
/// owner, and failover is already reassigning it.
fn relocation_member_owner<'a>(
    domain: &DomainName,
    placement: &'a DomainPlacement,
    member: &NodeUnitRef,
    live_nodes: &BTreeSet<ClusterNodeName>,
) -> error_stack::Result<&'a ClusterNodeName, RelocationError> {
    let scheduled = placement.unit(member).ok_or_else(|| {
        Report::new(RelocationError::MemberNotScheduled {
            domain: domain.clone(),
            member: member.node.clone(),
        })
    })?;
    let owner = scheduled.execution_node().ok_or_else(|| {
        Report::new(RelocationError::MemberWithoutOwner {
            domain: domain.clone(),
            member: member.node.clone(),
        })
    })?;
    if !live_nodes.contains(owner) {
        return Err(Report::new(RelocationError::MemberOwnerUnavailable {
            member: member.node.clone(),
            owner: owner.clone(),
        }));
    }
    Ok(owner)
}

fn relay_without_materialized_state(node: &ScheduledNode) -> bool {
    matches!(node.config.as_ref(), Model::Relay(relay) if relay.materialized_state.is_none())
}

fn node_topology_run_state(
    topology: &ScheduleTopologyInputs,
    node: &ClusterNodeName,
) -> (bool, bool, Option<ClusterNodeIncarnation>) {
    let member = topology.members().contains(node);
    let lost = topology.lost_runs().iter().any(|run| run.node_id() == node);
    let incarnation = topology
        .records()
        .get(node)
        .map(|record| record.record.identity().incarnation());
    (member, lost, incarnation)
}

fn format_node_list(nodes: &[ClusterNodeName]) -> String {
    if nodes.is_empty() {
        "-".to_string()
    } else {
        nodes
            .iter()
            .map(|node| node.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        CreateJunction, JunctionName, ModelKind, ModelName, NodeSchedule, SchemaFingerprint, Unit,
    };

    use super::*;

    fn junction_node(name: &str, primary: &str, replicas: &[&str]) -> NodeSchedule {
        let identifier = ModelName::try_from(name).expect("test name must be an identifier");
        let mut assigned_nodes = vec![node_name(primary)];
        assigned_nodes.extend(replicas.iter().map(|node| node_name(node)));
        NodeSchedule::new(
            Model::Junction(CreateJunction {
                labels: Default::default(),
                memory_request: None,
                name: JunctionName::from(&identifier),
                from: nervix_models::ProcessorInputs::new(Vec::new(), Vec::new()),
                output_routes: nervix_models::ProcessorOutputs::new(Vec::new()),
                parametrized_by: nervix_models::NodeParametrization::unparametrized(),
                mode: Default::default(),
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            }),
            SchemaFingerprint::from_digest([1; 32]),
        )
        .placed_on(
            Some(ClusterNodeName::parse(primary).expect("valid node name")),
            assigned_nodes,
        )
    }

    fn schedule(nodes: Vec<NodeSchedule>) -> ScheduledDomain {
        ScheduledDomain::new(
            DomainName::parse("relocation_test").expect("valid domain"),
            nodes,
            Vec::new(),
        )
    }

    fn member(name: &str) -> NodeRef {
        NodeRef::new(
            ModelKind::Junction,
            ModelName::try_from(name).expect("test name must be a model name"),
        )
    }

    fn node_name(raw: &str) -> ClusterNodeName {
        ClusterNodeName::parse(raw).expect("valid node name")
    }

    fn live(nodes: &[&str]) -> BTreeSet<ClusterNodeName> {
        nodes
            .iter()
            .map(|node| ClusterNodeName::parse(node).expect("valid node name"))
            .collect()
    }

    #[nervix_primitives::test]
    async fn a_cordoned_destination_keeps_its_typed_relocation_reason() {
        use crate::application::test_fixtures::{TestService, build_test_service};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let destination = service.inner.consensus.local_node_id().clone();
        service
            .inner
            .consensus
            .set_node_cordoned(destination.clone(), true)
            .await
            .expect("the cordon commits");
        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let planning = service
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        let error = SessionServiceImpl::validate_relocation_destination(
            &destination,
            &inputs,
            &planning.live_node_ids(),
            planning.terminating_node_ids(),
            &std::collections::BTreeMap::new(),
        )
        .expect_err("a live cordoned voter is not a relocation destination");
        assert!(
            matches!(error.current_context(), RelocationError::DestinationCordoned { node } if node == &destination)
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }

    #[nervix_primitives::test]
    async fn a_terminating_cordoned_destination_keeps_its_typed_relocation_reason() {
        use crate::application::test_fixtures::{TestService, build_test_service};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let destination = service.inner.consensus.local_node_id().clone();
        service
            .inner
            .consensus
            .set_node_cordoned(destination.clone(), true)
            .await
            .expect("the cordon commits");
        service.inner.cluster.mark_local_terminating().await;
        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let planning = service
            .capture_domain_schedule_planning_snapshot(&inputs)
            .await;
        let error = SessionServiceImpl::validate_relocation_destination(
            &destination,
            &inputs,
            &planning.live_node_ids(),
            planning.terminating_node_ids(),
            &std::collections::BTreeMap::new(),
        )
        .expect_err("a terminating cordoned voter is not a relocation destination");
        assert!(
            matches!(error.current_context(), RelocationError::DestinationTerminating { node } if node == &destination)
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }

    #[test]
    fn resolves_a_live_owner() {
        let schedule = schedule(vec![junction_node("route", "node-1", &["node-2"])]);
        let domain = schedule.domain().clone();
        assert_eq!(
            relocation_member_owner(
                &domain,
                &schedule.placement,
                &NodeUnitRef::new(member("route"), Unit::SINGLE),
                &live(&["node-1"])
            )
            .assured("a live owner must resolve"),
            &node_name("node-1")
        );
    }

    #[test]
    fn rejects_a_member_whose_owner_is_unavailable() {
        let schedule = schedule(vec![junction_node("route", "node-3", &[])]);
        let domain = schedule.domain().clone();
        let error = relocation_member_owner(
            &domain,
            &schedule.placement,
            &NodeUnitRef::new(member("route"), Unit::SINGLE),
            &live(&["node-1", "node-2"]),
        )
        .expect_err("an unavailable owner must be rejected");
        let expected_member = member("route");
        assert!(matches!(
            error.current_context(),
            RelocationError::MemberOwnerUnavailable { member, owner }
                if member == &expected_member && owner == &node_name("node-3")
        ));
    }

    #[test]
    fn rejects_a_member_that_is_not_scheduled() {
        let schedule = schedule(Vec::new());
        let domain = schedule.domain().clone();
        let error = relocation_member_owner(
            &domain,
            &schedule.placement,
            &NodeUnitRef::new(member("route"), Unit::SINGLE),
            &live(&["node-1"]),
        )
        .expect_err("an unscheduled member must be rejected");
        let expected_member = member("route");
        assert!(matches!(
            error.current_context(),
            RelocationError::MemberNotScheduled { domain, member }
                if domain == &DomainName::parse("relocation_test").expect("valid domain")
                    && member == &expected_member
        ));
    }

    #[test]
    fn relocating_one_partition_preserves_its_sibling_and_the_siblings_group() {
        use nervix_models::{
            CreateSchema, NodeParametrization, ParseAsType, PlacementGroup,
            ResolvedParametrization, SchemaField,
        };
        let mut node = junction_node("route", "node-1", &["node-3"]);
        let Model::Junction(model) = node.node.config.as_mut() else {
            panic!("the fixture is a junction");
        };
        model.parametrized_by = NodeParametrization::ParametrizedBy {
            parametrizer: "tenants".try_into().assured("valid name"),
        };
        node = node.with_resolved_parametrization(Some(ResolvedParametrization::parametrized(
            "tenants".try_into().assured("valid name"),
            CreateSchema {
                labels: Default::default(),
                name: "tenant_key".try_into().assured("valid name"),
                fields: vec![SchemaField {
                    name: "tenant".try_into().assured("valid name"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                }],
            },
            nervix_models::ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(2u16)),
        )));
        assert!(node.placement.place_unit(
            Unit::partition(0),
            Some(node_name("node-1")),
            vec![node_name("node-1"), node_name("node-3")]
        ));
        assert!(node.placement.place_unit(
            Unit::partition(1),
            Some(node_name("node-3")),
            vec![node_name("node-3"), node_name("node-1")]
        ));
        let moved = NodeUnitRef::new(node.identity(), Unit::partition(0));
        let groups = (0..2)
            .map(|index| PlacementGroup {
                members: vec![NodeUnitRef::new(node.identity(), Unit::partition(index))],
            })
            .collect();
        let current = ScheduledDomain::new(
            "relocation_test".try_into().assured("valid name"),
            [node],
            groups,
        );
        let planned = planned_relocation_schedule(
            &current,
            &current,
            &node_name("node-2"),
            std::slice::from_ref(&moved),
            1,
            &live(&["node-1", "node-2", "node-3"]),
            &crate::application::scheduling::UnitTargets::unconstrained(live(&[
                "node-1", "node-2", "node-3",
            ])),
        );
        let sibling = NodeUnitRef::new(moved.node.clone(), Unit::partition(1));
        assert_eq!(
            planned.placement.unit(&sibling),
            current.placement.unit(&sibling)
        );
        assert_eq!(
            planned.schedule, current.schedule,
            "a relocation leaves the domain's Models as they are"
        );
        assert_eq!(
            planned
                .placement
                .group_primary(&planned.schedule.placement_groups[0]),
            Some(&node_name("node-2"))
        );
        assert_eq!(
            planned
                .placement
                .unit(&moved)
                .assured("the moved partition stays scheduled")
                .assigned_nodes,
            vec![node_name("node-2"), node_name("node-1")]
        );
    }

    #[test]
    fn relocation_schedule_puts_the_former_owner_first_among_replicas() {
        let current = schedule(vec![junction_node("route", "node-1", &["node-3"])]);
        let desired = schedule(vec![junction_node("route", "node-2", &["node-3"])]);
        let planned = planned_relocation_schedule(
            &current,
            &desired,
            &ClusterNodeName::parse("node-2").expect("valid name"),
            &[NodeUnitRef::new(member("route"), Unit::SINGLE)],
            1,
            &live(&["node-1", "node-2", "node-3"]),
            &crate::application::scheduling::UnitTargets::unconstrained(live(&[
                "node-1", "node-2", "node-3",
            ])),
        );
        let node = planned.placement.of(&member("route"));
        assert_eq!(
            node.single_unit().primary_node.as_ref(),
            Some(&node_name("node-2"))
        );
        assert_eq!(
            node.single_unit().assigned_nodes,
            vec![node_name("node-2"), node_name("node-1")]
        );
    }

    #[test]
    fn a_replica_count_of_zero_leaves_the_former_owner_behind() {
        let current = schedule(vec![junction_node("route", "node-1", &[])]);
        let desired = schedule(vec![junction_node("route", "node-2", &[])]);
        let planned = planned_relocation_schedule(
            &current,
            &desired,
            &ClusterNodeName::parse("node-2").expect("valid name"),
            &[NodeUnitRef::new(member("route"), Unit::SINGLE)],
            0,
            &live(&["node-1", "node-2"]),
            &crate::application::scheduling::UnitTargets::unconstrained(live(&[
                "node-1", "node-2",
            ])),
        );
        let node = planned.placement.of(&member("route"));
        assert_eq!(node.single_unit().assigned_nodes, vec![node_name("node-2")]);
    }

    #[nervix_primitives::test]
    async fn a_commit_refused_by_a_leader_that_cannot_confirm_it_leads_answers_as_a_non_leader() {
        use nervix_consensus::LeadershipObservation;

        use crate::application::{
            command_result::{CommandDisposition, LeaderRedirect, NodeLocation},
            test_fixtures::{TestService, build_test_service},
        };

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let destination = node_name("node-2");
        let observed_leader = node_name("node-3");

        let lapsed_lease = Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::UnconfirmedLease { term: 2 },
        });
        let answer = service
            .refused_relocation_commit(&destination, &domain, &lapsed_lease)
            .await;
        assert_eq!(
            answer.disposition,
            CommandDisposition::NotLeader(LeaderRedirect::UnconfirmedLease { term: 2 })
        );

        let moved_leadership = Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::Leader(observed_leader.clone()),
        });
        let answer = service
            .refused_relocation_commit(&destination, &domain, &moved_leadership)
            .await;
        assert_eq!(
            answer.disposition,
            CommandDisposition::NotLeader(LeaderRedirect::Leader(NodeLocation {
                node: observed_leader,
                grpc_url: None,
                web_console_url: None,
            }))
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }

    #[nervix_primitives::test]
    async fn a_commit_refused_for_a_changed_schedule_fails_the_relocation() {
        use nervix_consensus::ConsensusConflict;

        use crate::application::{
            command_result::CommandDisposition,
            test_fixtures::{TestService, build_test_service},
        };

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let destination = node_name("node-2");
        let stale_plan = Report::new(ConsensusError::Conflict(ConsensusConflict::Reason(
            "schedule changed".to_string(),
        )));

        let answer = service
            .refused_relocation_commit(&destination, &domain, &stale_plan)
            .await;

        assert_eq!(answer.disposition, CommandDisposition::Failed);
        assert_eq!(
            answer.message,
            "failed to commit the relocation onto node 'node-2' for domain 'default': consensus \
             state changed: schedule changed"
        );
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }

    #[test]
    fn replan_classification_retries_node_and_unit_churn_but_not_model_or_config_changes() {
        let domain = DomainName::parse("default").expect("valid domain");
        let node = node_name("node-3");
        let unit = NodeUnitRef::new(member("route"), Unit::SINGLE);
        let vhost = nervix_models::VhostName::parse("api").expect("valid vhost");

        for replannable in [
            DomainReadConflict::Run {
                domain: domain.clone(),
                node: node.clone(),
            },
            DomainReadConflict::Eligibility {
                domain: domain.clone(),
                node: node.clone(),
            },
            DomainReadConflict::Membership {
                domain: domain.clone(),
                node: node.clone(),
            },
            DomainReadConflict::Voters {
                domain: domain.clone(),
                node: node.clone(),
            },
            DomainReadConflict::Unit {
                domain: domain.clone(),
                unit,
            },
        ] {
            assert!(
                SessionServiceImpl::read_conflict_allows_replan(&replannable),
                "expected {replannable:?} to trigger re-planning"
            );
            assert!(SessionServiceImpl::stale_planning_allows_replan(
                &SchedulePlanningStale::Read(replannable.clone())
            ));
            assert!(SessionServiceImpl::consensus_refusal_allows_replan(
                &ConsensusError::Conflict(ConsensusConflict::DomainReads { cause: replannable })
            ));
        }

        assert!(SessionServiceImpl::stale_planning_allows_replan(
            &SchedulePlanningStale::Eligibility {
                domain: domain.clone(),
            }
        ));

        for terminal in [
            DomainReadConflict::Domain(domain.clone()),
            DomainReadConflict::Resources(domain.clone()),
            DomainReadConflict::Schedule(domain.clone()),
            DomainReadConflict::Parameters(domain.clone()),
            DomainReadConflict::Hostname {
                domain: domain.clone(),
                vhost: vhost.clone(),
                hostname: "example.test".to_string(),
                owner_domain: domain.clone(),
                owner_vhost: vhost,
            },
        ] {
            assert!(
                !SessionServiceImpl::read_conflict_allows_replan(&terminal),
                "expected {terminal:?} to end the relocation immediately"
            );
            assert!(!SessionServiceImpl::stale_planning_allows_replan(
                &SchedulePlanningStale::Read(terminal.clone())
            ));
            assert!(!SessionServiceImpl::consensus_refusal_allows_replan(
                &ConsensusError::Conflict(ConsensusConflict::DomainReads { cause: terminal })
            ));
        }

        assert!(!SessionServiceImpl::consensus_refusal_allows_replan(
            &ConsensusError::RaftWrite
        ));
        assert!(!SessionServiceImpl::consensus_refusal_allows_replan(
            &ConsensusError::LeadershipLost {
                observed: nervix_consensus::LeadershipObservation::NoLeader,
            }
        ));
    }

    #[nervix_primitives::test]
    async fn a_begin_refused_by_consensus_keeps_its_reason_and_redirects_on_leadership_loss() {
        use nervix_consensus::LeadershipObservation;

        use crate::application::{
            command_result::{CommandDisposition, LeaderRedirect, NodeLocation},
            test_fixtures::{TestService, build_test_service},
        };

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let destination = node_name("node-2");

        let begin_conflict =
            Report::new(ConsensusError::Conflict(ConsensusConflict::DomainReads {
                cause: DomainReadConflict::Schedule(domain.clone()),
            }))
            .change_context(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: "ownership handoff",
                reason: "failed to record move begin".to_string(),
            });
        let answer = service
            .refused_relocation_begin(&destination, &domain, &begin_conflict)
            .await;
        assert_eq!(answer.disposition, CommandDisposition::Failed);
        assert_eq!(
            answer.message,
            "failed to commit the relocation onto node 'node-2' for domain 'default': consensus \
             state changed: domain 'default' schedule changed"
        );

        let observed_leader = node_name("node-3");
        let begin_leadership_lost = Report::new(ConsensusError::LeadershipLost {
            observed: LeadershipObservation::Leader(observed_leader.clone()),
        })
        .change_context(DomainAlterError::EntityGate {
            domain: domain.clone(),
            operation: "ownership handoff",
            reason: "failed to record move begin".to_string(),
        });
        let answer = service
            .refused_relocation_begin(&destination, &domain, &begin_leadership_lost)
            .await;
        assert_eq!(
            answer.disposition,
            CommandDisposition::NotLeader(LeaderRedirect::Leader(NodeLocation {
                node: observed_leader,
                grpc_url: None,
                web_console_url: None,
            }))
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }

    #[nervix_primitives::test]
    async fn wait_for_skipped_participant_change_stops_on_shutdown() {
        use crate::application::test_fixtures::{TestService, build_test_service};

        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let inputs = service
            .inner
            .consensus
            .domain_planning_inputs(&domain)
            .await;
        let skipped = node_name("node-3");
        service.inner.drain_support_shutdown.cancel();

        assert!(
            !service
                .wait_for_skipped_participant_change(&inputs, &skipped)
                .await
        );

        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).expect("remove the throwaway database");
    }
}
