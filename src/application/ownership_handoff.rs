//! Moving a runtime entity's owned state from one node to another without losing it.
//!
//! Layer: control plane.
//!
//! - **Owns.** The planned handoff of a recorded move: its begin, the incarnations it is valid
//!   for, the nodes its hold fences, the capture, prepare, confirm, switch, activate and end steps,
//!   and the forced recovery when a source node is gone.
//! - **Depends on.** Consensus for the move's record, the interconnect to drive each step, the
//!   entity gate to hold the entity, the revision barrier to wait for the hold's participants, and
//!   the executor that takes a move over once its run ends.
//! - **Must not know.** Which schedule change asked for the move.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use fingerprints::HandoffFingerprints;
use futures_util::{StreamExt, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    ConsensusError, ConsensusTransactionError, DomainChange, DomainMutationLease,
    DomainMutationOwner, DomainPlanningInputs, LeaderTenure, LeadershipObservation,
};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    ConfirmOwnershipHandoffStateRequest as RemoteConfirmOwnershipHandoffStateRequest,
    DiscardForcedOwnershipRecoveryRequest, EntityGatePurpose, ForcedOwnershipRecoveryRound,
    HandlerRegistrationError, OwnershipHandoffFailure,
    PrepareForcedOwnershipRecoveryRequest as RemotePrepareForcedOwnershipRecoveryRequest,
    PrepareOwnershipHandoffStateRequest as RemotePrepareOwnershipHandoffStateRequest, RetryEnd,
    Transport,
};
use nervix_models::{
    ChangeDependencies, ClusterNodeIncarnation, ClusterNodeName, DomainName, DomainWrites,
    ModelsWrite, MoveId, MoveKind, MovePhase, MoveStep, MoveWrite, NodePlacement, NodeRef, NodeRun,
    NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipStateResetCause, OwnershipTransition,
    PlacedNode, ScheduledDomain, ScheduledNode, Unit, UnitMove,
};
use nervix_primitives::{sync::StdArc, time::uuid_v7};
use tracing::{debug, info, warn};

use super::{
    completion::{
        ApplicationRevisionParticipants, ApplicationRevisionPhase, wait_for_application_revision,
    },
    domain_lifecycle::DomainAlterError,
    entity_gate::{ClusterEntityGate, ClusterEntityGateScope, EntityGateParticipants, GateHolder},
    owed_request::{self, CommittedMember, Owed},
    prepared_takeovers::TakeoverRound,
    recorded_move::MoveRun,
    session_service::SessionServiceImpl,
    transaction::TransactionStepImpactRecorder,
};
use crate::{
    registry::{
        EntityGateEngagementOrder, EntityGatePlan, EntityHoldPhase, OwnershipFingerprints,
        PlannedClusterRevision, RecordCarriers, ownership_handoff_gate_participants,
    },
    runtime::{
        OwnershipHandoffActivationFailure, OwnershipHandoffError, OwnershipHandoffResult, Runtime,
    },
};

/// The scopes a planned move's hold grows to after its first, with what engaging and draining them
/// needs: the schedules the move goes between, the former owners that must stay live, and the
/// deadline of the move's preparation.
struct LaterHoldScopes<'a> {
    domain: &'a DomainName,
    current: &'a ScheduledDomain,
    planned: &'a ScheduledDomain,
    scopes: &'a [EntityHoldPhase],
    former_owners: &'a [ClusterNodeName],
    /// Where the records of the move's ingestors can wait to be finished.
    carriers: &'a RecordCarriers,
    /// The order in which the participants of each scope engage.
    engagement_order: &'a EntityGateEngagementOrder,
    preparation_deadline: nervix_primitives::time::Instant,
    handoff: &'a mut PlannedOwnershipHandoff,
}
pub(in crate::application) struct PlannedOwnershipHandoff {
    /// The recorded move, the leadership that runs it and the revision that recorded it.
    step: MoveStep,
    /// The part each unit the move's switch places on a destination takes in it.
    switched: BTreeMap<NodeUnitRef, UnitMove>,
    node_incarnations: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    /// The nodes on which the base or the target schedule runs part of the moved unit's boundary,
    /// live or not when the hold was planned.
    participants: BTreeSet<ClusterNodeName>,
    /// Every move whose copy was prepared, with how many checkpoints its input carried.
    attempts: BTreeMap<NodeUnitRef, AttemptedOwnershipHandoffMove>,
    gate: ClusterEntityGate,
    /// The leadership that runs the move: the only one under which it may be switched.
    tenure: LeaderTenure,
    pub(in crate::application) moves: Vec<PlannedOwnershipMove>,
    pub(in crate::application) started_at: nervix_primitives::time::Instant,
    preparation_deadline: nervix_primitives::time::Instant,
    /// How long the command waits for the destinations to activate before it answers; the hold
    /// itself has no limit.
    activation_deadline: nervix_primitives::time::Instant,
    activation_bound: ActivationBound,
    /// This node's run of the move, which the executor leaves the move to while it lasts.
    run: MoveRun,
}

/// What bounds the wait for a committed move to activate on its destination.
#[derive(Debug, Clone, Copy)]
enum ActivationBound {
    /// This long after the commit, whatever the move's earlier phases took.
    AfterCommit(Duration),
    /// The deadline a stopping node set for the whole move when it began.
    WholeMove,
}

impl PlannedOwnershipHandoff {
    /// The leadership that runs the move, which the write that switches it carries.
    pub(in crate::application) const fn tenure(&self) -> &LeaderTenure {
        &self.tenure
    }

    /// `change`, which places the moved units where the move takes them, as the write that switches
    /// the move: it switches every unit the move places on a destination. The begin left every
    /// unit's generation as it was, so the change reads the units as its plan did.
    ///
    /// Any non-required gate-only participant that became lost before holding the move's gate has
    /// its run read updated to lost while keeping the same run identity, so consensus accepts the
    /// switch while that run stays lost and still refuses it if the node restarts or its loss is
    /// withdrawn before commit.
    pub(in crate::application) fn switching(&self, mut change: DomainChange) -> DomainChange {
        for (unit, unit_move) in &self.switched {
            change
                .writes
                .moves
                .insert(unit.clone(), MoveWrite::Switch(Box::new(unit_move.clone())));
        }
        let required_runs = self
            .moves
            .iter()
            .flat_map(|moved| {
                moved
                    .source_nodes()
                    .into_iter()
                    .chain(moved.preparation_nodes())
            })
            .collect::<BTreeSet<_>>();
        for node in self.gate.skipped_lost_participants() {
            if !required_runs.contains(node) {
                change.reads.record_run_lost(node);
            }
        }
        change
    }

    /// The non-required gate participants skipped as lost while engaging this handoff's hold.
    pub(in crate::application) fn skipped_lost_participants(&self) -> &BTreeSet<ClusterNodeName> {
        self.gate.skipped_lost_participants()
    }

    /// The nodes the move places its units on.
    pub(in crate::application) fn destination_nodes(&self) -> BTreeSet<ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        for moved in &self.moves {
            nodes.insert(moved.destination.clone());
        }
        nodes
    }

    /// Starts the bound of the wait for the switched move to activate. The move's holds stay
    /// until its end is recorded, whatever the activation answers.
    fn begin_activation_bound(&mut self) {
        if let ActivationBound::AfterCommit(phase) = self.activation_bound
            && let Some(deadline) = nervix_primitives::time::Instant::now().checked_add(phase)
        {
            self.activation_deadline = deadline;
        }
    }
}

/// What a requester gives the planned handoff of the move it records: the change that switches the
/// move, whose reads also fence the move's begin, and what the requester writes under.
#[derive(Clone, Copy)]
pub(in crate::application) struct MovePlan<'a> {
    pub(in crate::application) change: &'a DomainChange,
    pub(in crate::application) writer: MoveWriter<'a>,
}

/// What a requester makes the begin and the switch of its move under.
#[derive(Clone, Copy)]
pub(in crate::application) enum MoveWriter<'a> {
    /// The domain mutation the requester holds, or none, which every change of the domain but an
    /// observed partition topology is made under.
    Mutation(Option<&'a DomainMutationLease>),
    /// The partition watcher, whose writes the leadership that observed the topology fences, beside
    /// any domain mutation another requester holds.
    PartitionTopology,
}

impl MovePlan<'_> {
    /// The command that asked for the move, which learns the move's outcome when it ends.
    fn origin(&self) -> Option<nervix_models::CommandExecutionReference> {
        let MoveWriter::Mutation(mutation) = self.writer else {
            return None;
        };
        command_origin(mutation).cloned()
    }
}

/// The command whose execution holds `mutation`, when a command does rather than a transaction.
pub(in crate::application) fn command_origin(
    mutation: Option<&DomainMutationLease>,
) -> Option<&nervix_models::CommandExecutionReference> {
    match mutation?.owner() {
        DomainMutationOwner::Command(reference) => Some(reference),
        DomainMutationOwner::Transaction(_) => None,
    }
}

/// What is known of a planned move's schedule write once it failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum PlannedMoveCommit {
    /// The write took no effect and never will, so the hold may be released at once.
    NotRecorded,
    /// The write may still be recorded, so the hold lasts until that is settled: the source may not
    /// move past the state the move copies.
    MayBeRecorded,
}

impl PlannedMoveCommit {
    /// What a schedule write that consensus did not accept says about the move.
    pub(in crate::application) fn of_failed_write(error: &Report<ConsensusError>) -> Self {
        Self::of_refusal(error.current_context())
    }

    /// What a failed attempt to commit a move says about it: the refusal of the schedule write
    /// beneath the report, or that nothing was written.
    pub(in crate::application) fn of_failed_commit<C>(error: &Report<C>) -> Self {
        match error.downcast_ref::<ConsensusError>() {
            Some(refusal) => Self::of_refusal(refusal),
            None => Self::NotRecorded,
        }
    }

    /// What a failed transaction step that commits a move says about it.
    pub(in crate::application) fn of_failed_transaction_step<C>(error: &Report<C>) -> Self {
        match error.downcast_ref::<ConsensusTransactionError>() {
            // The state machine applied the proposal and refused it.
            Some(ConsensusTransactionError::Mutation(_)) => Self::NotRecorded,
            Some(ConsensusTransactionError::InvalidResponse) => Self::MayBeRecorded,
            Some(ConsensusTransactionError::Consensus) | None => Self::of_failed_commit(error),
        }
    }

    fn of_refusal(error: &ConsensusError) -> Self {
        match error {
            // Refused by the state machine, or before the log held the entry.
            ConsensusError::Conflict(_)
            | ConsensusError::LogRetentionSaturated { .. }
            | ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { .. },
            } => Self::NotRecorded,
            // The entry may be in the log, whether another node leads now or the write's fate was
            // lost with this node's leadership or storage.
            _ => Self::MayBeRecorded,
        }
    }
}

/// What every capture and preparation request of one planned handoff carries.
struct PlannedHandoffRequestScope<'a> {
    step: &'a MoveStep,
    domain: &'a DomainName,
    node_incarnations: &'a BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    preparation_deadline: nervix_primitives::time::Instant,
}

impl PlannedHandoffRequestScope<'_> {
    fn incarnation(&self, node: &ClusterNodeName) -> ClusterNodeIncarnation {
        *self
            .node_incarnations
            .get(node)
            .verified("every handoff participant was found in live gossip before the handoff")
    }

    fn preparation_request(
        &self,
        moved: &PlannedOwnershipMove,
        input: nervix_interconnect::OwnershipHandoffInput,
    ) -> RemotePrepareOwnershipHandoffStateRequest {
        RemotePrepareOwnershipHandoffStateRequest {
            step: self.step.clone(),
            source: moved.former_owner.clone(),
            destination: moved.destination.clone(),
            source_incarnation: self.incarnation(&moved.former_owner),
            destination_incarnation: self.incarnation(&moved.destination),
            domain: self.domain.clone(),
            unit: moved.unit,
            entity: moved.entity.clone(),
            input,
        }
    }

    fn failure(&self, reason: String) -> Report<DomainAlterError> {
        Report::new(DomainAlterError::EntityGate {
            domain: self.domain.clone(),
            operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
            reason,
        })
    }

    /// The failure of this handoff's gate that `cause` produced, with `cause` kept beneath it.
    fn failure_caused_by(
        &self,
        cause: Report<OwnershipHandoffError>,
        reason: String,
    ) -> Report<DomainAlterError> {
        cause.change_context(DomainAlterError::EntityGate {
            domain: self.domain.clone(),
            operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
            reason,
        })
    }
}

#[derive(Clone)]
struct AttemptedOwnershipHandoffMove {
    moved: PlannedOwnershipMove,
    input_checkpoint_count: usize,
}

/// The part each unit of one recorded move takes in it.
#[derive(Debug, Default)]
struct MoveParts {
    /// Every unit of the current schedule the move moves or reads, which its begin records.
    begun: BTreeMap<NodeUnitRef, UnitMove>,
    /// Every unit the move places on a destination, which its switch records.
    switched: BTreeMap<NodeUnitRef, UnitMove>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct DrainMove {
    pub(in crate::application) label: String,
    pub(in crate::application) promoted_replica: Option<ClusterNodeName>,
    pub(in crate::application) fallback_node: Option<ClusterNodeName>,
}

#[derive(Clone, Copy)]
pub(in crate::application) enum AssignmentRelocation {
    Planned,
    Failure,
}

/// Eligible destination nodes for a relocation and whether the node being left may stay as a
/// replica under winning `REQUIRE` rules.
#[derive(Debug, Clone, Copy)]
pub(in crate::application) struct RelocationTargets<'a> {
    pub(in crate::application) nodes: &'a BTreeSet<ClusterNodeName>,
    pub(in crate::application) former_owner_admitted: bool,
}

impl AssignmentRelocation {
    pub(in crate::application) fn preferred_target(
        self,
        desired_target: Option<ClusterNodeName>,
        existing_replica: Option<ClusterNodeName>,
    ) -> Option<ClusterNodeName> {
        match self {
            Self::Planned => {
                if let Some(desired_target) = desired_target {
                    Some(desired_target)
                } else {
                    existing_replica
                }
            }
            Self::Failure => {
                if let Some(existing_replica) = existing_replica {
                    Some(existing_replica)
                } else {
                    desired_target
                }
            }
        }
    }

    /// Whether the move replaces an owner that could not hand its state over. Its forced recovery
    /// starts a new guest-state lifetime for every branch, so no snapshot the former owner or a
    /// stale replica still holds can become current again, whatever revision it carries.
    pub(in crate::application) fn replaces_owner_state(self) -> bool {
        match self {
            Self::Planned => false,
            Self::Failure => true,
        }
    }

    pub(in crate::application) fn retains_former_owner_as_replica(self) -> bool {
        match self {
            Self::Planned => true,
            Self::Failure => false,
        }
    }

    pub(in crate::application) fn ordered_assignment<'a>(
        self,
        target: &ClusterNodeName,
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: RelocationTargets<'_>,
        assignment_slots: usize,
        ordered_candidates: impl IntoIterator<Item = &'a ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        let former_owner_is_live = live_nodes.contains(unavailable_node_id);
        let former_owner_differs_from_target = unavailable_node_id != target;
        let retain_former_owner = self.retains_former_owner_as_replica()
            && former_owner_is_live
            && former_owner_differs_from_target
            && targets.former_owner_admitted;

        let mut assigned_nodes = vec![target.clone()];
        if retain_former_owner {
            assigned_nodes.push(unavailable_node_id.clone());
        }

        for candidate in ordered_candidates {
            let candidate_is_target_eligible = targets.nodes.contains(candidate);
            let candidate_is_retained_former_owner =
                retain_former_owner && candidate == unavailable_node_id;
            let candidate_is_eligible =
                candidate_is_target_eligible || candidate_is_retained_former_owner;
            if !candidate_is_eligible {
                continue;
            }

            let candidate_is_already_assigned = assigned_nodes.contains(candidate);
            if candidate_is_already_assigned {
                continue;
            }
            assigned_nodes.push(candidate.clone());
        }

        assigned_nodes.truncate(assignment_slots);
        assigned_nodes
    }

    pub(in crate::application) fn ownership_transition(
        self,
        source: ClusterNodeName,
        destination: ClusterNodeName,
        node: &ScheduledNode,
        promoted_replica: bool,
    ) -> OwnershipTransition {
        let state_recovery = match self {
            Self::Planned => OwnershipStateRecoveryOutcome::Complete,
            Self::Failure if promoted_replica => OwnershipStateRecoveryOutcome::Unverified,
            Self::Failure => OwnershipStateRecoveryOutcome::Reset,
        };
        // A promoted replica's preparation reports what its destination could not continue, the
        // state no replica keeps included, before the recovery is published.
        let resets = if state_recovery == OwnershipStateRecoveryOutcome::Reset {
            node.ownership_state_components()
                .into_iter()
                .map(|component| {
                    component.failover_reset(OwnershipStateResetCause::MissingCheckpoint)
                })
                .collect()
        } else {
            Vec::new()
        };
        OwnershipTransition {
            id: uuid_v7().to_string(),
            source,
            destination,
            state_recovery,
            resets,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct PlannedOwnershipMove {
    pub(in crate::application) entity: NodeRef,
    pub(in crate::application) unit: Unit,
    pub(in crate::application) former_owner: ClusterNodeName,
    pub(in crate::application) destination: ClusterNodeName,
    replicas: Vec<ClusterNodeName>,
    promoted_replica: bool,
    input: PlannedOwnershipInput,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PlannedOwnershipInput {
    Unit,
    IngestorUnits(StdArc<PlannedIngestorUnitLayout>),
}

#[derive(Debug, PartialEq, Eq)]
struct PlannedIngestorUnitLayout {
    sources: Vec<(Unit, ClusterNodeName)>,
    count: std::num::NonZeroU64,
    schema_fingerprint: nervix_models::SchemaFingerprint,
    kafka_offsets: bool,
}

impl PlannedOwnershipMove {
    fn source_nodes(&self) -> Vec<&ClusterNodeName> {
        match &self.input {
            PlannedOwnershipInput::Unit => vec![&self.former_owner],
            PlannedOwnershipInput::IngestorUnits(layout) => {
                layout.sources.iter().map(|(_, node)| node).collect()
            }
        }
    }

    fn preparation_nodes(&self) -> Vec<&ClusterNodeName> {
        let mut nodes = vec![&self.destination];
        if matches!(&self.input, PlannedOwnershipInput::IngestorUnits(_)) {
            nodes.extend(self.replicas.iter());
        }
        nodes
    }
}

pub(in crate::application) struct ForcedOwnershipRecoveryCoordinator<'a> {
    pub(in crate::application) recovery_budget: Duration,
    pub(in crate::application) runtime: &'a Runtime,
    pub(in crate::application) interconnect: &'a Transport,
    pub(in crate::application) local_node_id: &'a ClusterNodeName,
    pub(in crate::application) node_incarnations:
        &'a BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
}

/// Retains every request that might have reached a participant. A decision that is refused
/// before publication, or rejected by the commit fence, owns their cleanup.
pub(super) struct ForcedRecoveryPreparations<'a> {
    service: &'a SessionServiceImpl,
    tenure: LeaderTenure,
    round: ForcedOwnershipRecoveryRound,
    /// Lists the units that move for whoever relies on their owners, until this decision is applied
    /// or given up. A decision that moves none has no list.
    listed: Option<TakeoverRound<'a>>,
    attempts: Vec<RemotePrepareForcedOwnershipRecoveryRequest>,
    source_attempts: Vec<(ClusterNodeName, RemotePrepareForcedOwnershipRecoveryRequest)>,
    publication_may_be_applied: bool,
    publication_confirmed: bool,
}

impl<'a> ForcedRecoveryPreparations<'a> {
    pub(super) fn new(
        service: &'a SessionServiceImpl,
        tenure: LeaderTenure,
        round: ForcedOwnershipRecoveryRound,
    ) -> Self {
        Self {
            service,
            tenure,
            round,
            listed: None,
            attempts: Vec::new(),
            source_attempts: Vec::new(),
            publication_may_be_applied: false,
            publication_confirmed: false,
        }
    }

    /// Lists the units of `moves` as being taken over. A destination may choose the copy it goes on
    /// from as soon as it is asked, so this precedes every request.
    fn list_units(&mut self, domain: &DomainName, moves: &[PlannedOwnershipMove]) {
        let mut units = BTreeSet::new();
        for moved in moves {
            units.insert(NodeUnitRef::new(moved.entity.clone(), moved.unit));
            match &moved.input {
                PlannedOwnershipInput::Unit => {}
                PlannedOwnershipInput::IngestorUnits(layout) => {
                    for (source, _) in &layout.sources {
                        units.insert(NodeUnitRef::new(moved.entity.clone(), *source));
                    }
                }
            }
        }
        if units.is_empty() {
            return;
        }
        let takeovers = &self.service.inner.prepared_takeovers;
        let round = self.round.coordination.clone();
        self.listed = Some(takeovers.begin(round, domain.clone(), units));
    }

    pub(super) fn begin_publication(&mut self) {
        self.publication_may_be_applied = true;
    }

    pub(super) fn reject_publication(&mut self) {
        self.publication_may_be_applied = false;
    }

    pub(super) fn confirm_publication(&mut self) {
        self.publication_confirmed = true;
    }
}

impl Drop for ForcedRecoveryPreparations<'_> {
    fn drop(&mut self) {
        if self.publication_confirmed
            || (self.attempts.is_empty() && self.source_attempts.is_empty())
        {
            return;
        }
        let service = self.service.clone();
        let tenure = self.tenure.clone();
        let attempts = std::mem::take(&mut self.attempts)
            .into_iter()
            .map(|request| (request.destination.clone(), request))
            .chain(std::mem::take(&mut self.source_attempts))
            .collect::<Vec<_>>();
        let publication_uncertain = self.publication_may_be_applied;
        self.service.inner.service_tasks.spawn(async move {
            service
                .cleanup_forced_recovery_preparations(&tenure, publication_uncertain, attempts)
                .await;
        });
    }
}

/// Whether a forced recovery's schedule may be published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum ForcedRecoveryReadiness {
    /// Every move prepared, or recreates what its destination could not recover.
    Ready,
    /// The preparation could not verify every live copy or its destination within this attempt.
    /// Publishing could reset saved state, so the next scheduling pass prepares the move again.
    BudgetPassed,
}

impl ForcedOwnershipRecoveryCoordinator<'_> {
    pub(in crate::application) async fn prepare_schedule(
        &self,
        current: &ScheduledDomain,
        target: &mut ScheduledDomain,
        attempts: &mut ForcedRecoveryPreparations<'_>,
    ) -> ForcedRecoveryReadiness {
        let moves = planned_ownership_moves(Some(current), Some(target));
        attempts.list_units(current.domain(), &moves);
        let fingerprints = match HandoffFingerprints::for_forced_recovery(current, target, &moves) {
            Ok(fingerprints) => fingerprints,
            Err(reason) => {
                self.reset_every_move(current, target, OwnershipStateResetCause::InvalidCheckpoint);
                warn!(
                    domain = current.domain().as_str(),
                    error = %format_args!("{reason:#}"),
                    "forced ownership recovery could not fingerprint the units it moves"
                );
                return ForcedRecoveryReadiness::Ready;
            }
        };
        struct PreparedForcedMove {
            moved: PlannedOwnershipMove,
            transition_id: String,
            result: OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation>,
        }

        let mut preparations = FuturesUnordered::new();
        for moved in moves {
            nervix_primitives::task::consume_budget().await;
            let unit = NodeUnitRef::new(moved.entity.clone(), moved.unit);
            let Some(transition) = target
                .placement
                .unit(&unit)
                .and_then(|unit| unit.ownership_transition.as_ref())
            else {
                continue;
            };
            let unit_fingerprints = fingerprints.of_unit(&moved.entity, moved.unit);
            if transition.state_recovery == OwnershipStateRecoveryOutcome::Complete {
                continue;
            }
            let source_replicas = match current.placement.unit(&unit) {
                Some(placed) => placed
                    .assigned_nodes
                    .iter()
                    .filter(|node| {
                        *node != &moved.former_owner
                            && *node != &moved.destination
                            && self.node_incarnations.contains_key(*node)
                    })
                    .cloned()
                    .collect::<Vec<_>>(),
                None => Vec::new(),
            };
            let transition_id = transition.id.clone();
            let request = self
                .node_incarnations
                .get(&moved.destination)
                .map(|incarnation| RemotePrepareForcedOwnershipRecoveryRequest {
                    round: attempts.round.clone(),
                    recovery_budget: nervix_models::ClusterParameterDuration::try_from(
                        self.recovery_budget,
                    )
                    .assured(
                        "a validated forced-recovery budget fits its exact compact representation",
                    ),
                    operation_id: transition_id.clone(),
                    source: moved.former_owner.clone(),
                    destination: moved.destination.clone(),
                    destination_incarnation: *incarnation,
                    domain: current.domain().clone(),
                    unit: moved.unit,
                    entity: moved.entity.clone(),
                    base_schedule_fingerprint: unit_fingerprints.base,
                    target_schedule_fingerprint: unit_fingerprints.target,
                });
            if let Some(request) = &request {
                for replica in &source_replicas {
                    attempts
                        .source_attempts
                        .push((replica.clone(), request.clone()));
                }
                attempts.attempts.push(request.clone());
            }
            preparations.push(async move {
                let result = match request {
                    Some(request) => {
                        let deadline =
                            nervix_primitives::time::Instant::now() + self.recovery_budget;
                        let preparation = async {
                            // Every assigned source must stop confirming new copies before the
                            // destination reads its first one. A source can be live and cordoned,
                            // so it need not be the selected destination.
                            let mut held_sources = FuturesUnordered::new();
                            for replica in &source_replicas {
                                let source_request = request.clone();
                                held_sources.push(async move {
                                    if replica == self.local_node_id {
                                        self.runtime
                                            .prepare_forced_recovery_source(
                                                &source_request,
                                                deadline,
                                            )
                                            .await
                                    } else {
                                        let response = self.interconnect
                                            .request_by(
                                                replica,
                                                source_request,
                                                nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                                    deadline,
                                                ),
                                            )
                                            .await;
                                        let response = match response {
                                            Ok(response) => response,
                                            Err(error)
                                                if matches!(
                                                    error.current_context(),
                                                    nervix_interconnect::RequestError::TargetLeft { .. }
                                                ) => return Ok(()),
                                            Err(error) => {
                                                return Err(error.change_context(
                                                    OwnershipHandoffError::BudgetPassed,
                                                ));
                                            }
                                        };
                                        response.map_err(OwnershipHandoffError::of_remote_rejection)?;
                                        Ok(())
                                    }
                                });
                            }
                            while let Some(result) = held_sources.next().await {
                                result.map_err(|error| {
                                    error.change_context(OwnershipHandoffError::BudgetPassed)
                                })?;
                            }
                            if moved.destination == *self.local_node_id {
                                return self
                                    .runtime
                                    .prepare_forced_ownership_recovery(request, deadline)
                                    .await;
                            }
                            // The budget is the recovery's own ceiling: a destination that is slow
                            // while it lives fails this attempt, and the next pass asks again.
                            let response = self
                                .interconnect
                                .request_by(
                                    &moved.destination,
                                    request,
                                    nervix_interconnect::ExchangeDeadline::OperationCeiling(
                                        deadline,
                                    ),
                                )
                                .await;
                            let response = match response {
                                Ok(response) => response,
                                // A destination that has not answered cannot attest to any
                                // checkpoint selection. Even if the transport fails before the
                                // deadline, the next scheduling pass must retry, not reset.
                                Err(error) => {
                                    return Err(
                                        error.change_context(OwnershipHandoffError::BudgetPassed)
                                    );
                                }
                            };
                            response.map_err(OwnershipHandoffError::of_remote_rejection)
                        };
                        match nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            nervix_primitives::time::timeout_at(deadline, preparation)
                        )
                        .await
                        {
                            Ok(result) => result,
                            Err(_) => Err(Report::new(OwnershipHandoffError::BudgetPassed)),
                        }
                    }
                    None => {
                        let reason = format!(
                            "destination node '{}' has no live process incarnation",
                            moved.destination
                        );
                        Err(Report::new(OwnershipHandoffError::BudgetPassed)
                            .attach_printable(reason))
                    }
                };
                PreparedForcedMove {
                    moved,
                    transition_id,
                    result,
                }
            });
        }
        #[cfg(feature = "testing")]
        let mut confirmed = false;
        let mut readiness = ForcedRecoveryReadiness::Ready;
        while let Some(preparation) = preparations.next().await {
            nervix_primitives::task::consume_budget().await;
            let moved = preparation.moved;
            match preparation.result {
                Ok(prepared) => {
                    #[cfg(feature = "testing")]
                    {
                        confirmed = true;
                    }
                    Self::record_transition(
                        target,
                        &moved,
                        OwnershipTransition {
                            id: preparation.transition_id,
                            source: moved.former_owner.clone(),
                            destination: moved.destination.clone(),
                            state_recovery: prepared.state_recovery,
                            resets: prepared.resets,
                        },
                    );
                    warn!(
                        domain = current.domain().as_str(),
                        kind = moved.entity.kind.as_str(),
                        name = moved.entity.identifier.as_str(),
                        source = %moved.former_owner,
                        destination = %moved.destination,
                        state_recovery = prepared.state_recovery.as_ref(),
                        "forced ownership recovery prepared destination state"
                    );
                }
                Err(reason) if reason.current_context().is_budget_expiry() => {
                    readiness = ForcedRecoveryReadiness::BudgetPassed;
                    warn!(
                        domain = current.domain().as_str(),
                        kind = moved.entity.kind.as_str(),
                        name = moved.entity.identifier.as_str(),
                        source = %moved.former_owner,
                        destination = %moved.destination,
                        error = %format_args!("{reason:#}"),
                        "forced ownership recovery could not safely prepare its destination; \
                         the next scheduling pass prepares it again"
                    );
                }
                Err(reason) => {
                    Self::mark_reset(
                        target,
                        &moved,
                        preparation.transition_id,
                        OwnershipStateResetCause::MissingCheckpoint,
                    );
                    warn!(
                        domain = current.domain().as_str(),
                        kind = moved.entity.kind.as_str(),
                        name = moved.entity.identifier.as_str(),
                        source = %moved.former_owner,
                        destination = %moved.destination,
                        error = %format_args!("{reason:#}"),
                        "forced ownership recovery is publishing with recreated runtime state"
                    );
                }
            }
        }
        #[cfg(feature = "testing")]
        self.runtime
            .fault_injection()
            .observe_forced_recovery_preparation(current.domain(), confirmed)
            .await;
        readiness
    }

    fn reset_every_move(
        &self,
        current: &ScheduledDomain,
        target: &mut ScheduledDomain,
        cause: OwnershipStateResetCause,
    ) {
        for moved in planned_ownership_moves(Some(current), Some(target)) {
            Self::mark_reset(target, &moved, uuid_v7().to_string(), cause);
        }
    }

    fn mark_reset(
        target: &mut ScheduledDomain,
        moved: &PlannedOwnershipMove,
        id: String,
        cause: OwnershipStateResetCause,
    ) {
        let resets = target
            .schedule
            .nodes
            .get(&moved.entity)
            .verified("the forced recovery move was derived from this target schedule")
            .ownership_state_components()
            .into_iter()
            .map(|component| component.failover_reset(cause))
            .collect();
        Self::record_transition(
            target,
            moved,
            OwnershipTransition {
                id,
                source: moved.former_owner.clone(),
                destination: moved.destination.clone(),
                state_recovery: OwnershipStateRecoveryOutcome::Reset,
                resets,
            },
        );
    }

    fn record_transition(
        target: &mut ScheduledDomain,
        moved: &PlannedOwnershipMove,
        transition: OwnershipTransition,
    ) {
        target
            .placement
            .unit_mut(&NodeUnitRef::new(moved.entity.clone(), moved.unit))
            .verified("the moved unit exists in the target schedule")
            .ownership_transition = Some(transition);
    }
}

pub(in crate::application) fn prefer_former_owners_as_replicas(
    current: Option<&ScheduledDomain>,
    planned: &mut ScheduledDomain,
    live_nodes: &[ClusterNodeName],
    targets: &super::scheduling::UnitTargets,
) {
    let Some(current) = current else {
        return;
    };
    let live_nodes = live_nodes.iter().collect::<BTreeSet<_>>();
    let ScheduledDomain {
        schedule,
        placement,
    } = planned;
    for (identity, planned_placement) in placement.nodes_mut() {
        let current_placement = current.placement.of(identity);
        for (unit_id, planned_unit) in &mut planned_placement.units {
            let Some(current_unit) = current_placement.unit(*unit_id) else {
                continue;
            };
            let (Some(former_owner), Some(destination)) = (
                current_unit.execution_node(),
                planned_unit.execution_node().cloned(),
            ) else {
                continue;
            };
            let replica_slots = planned_unit.assigned_nodes.len();
            let member = NodeUnitRef::new(identity.clone(), *unit_id);
            if former_owner == &destination
                || replica_slots < 2
                || !live_nodes.contains(former_owner)
                || !targets.admits_member_replica(&schedule.placement_groups, &member, former_owner)
            {
                continue;
            }
            let mut assigned_nodes = vec![destination, former_owner.clone()];
            for assigned in &planned_unit.assigned_nodes {
                if !assigned_nodes.contains(assigned) {
                    assigned_nodes.push(assigned.clone());
                }
            }
            assigned_nodes.truncate(replica_slots);
            planned_unit.assigned_nodes = assigned_nodes;
        }
    }
}

pub(in crate::application) fn planned_ownership_moves(
    current: Option<&ScheduledDomain>,
    planned: Option<&ScheduledDomain>,
) -> Vec<PlannedOwnershipMove> {
    let (Some(current), Some(planned)) = (current, planned) else {
        return Vec::new();
    };
    let mut moves = Vec::new();
    for planned_node in planned.nodes() {
        let identity = planned_node.identity();
        let Some(current_node) = current.node(&identity) else {
            continue;
        };
        let layout = PlannedIngestorUnitLayout::between(current_node, planned_node);
        for (unit_id, planned_unit) in &planned_node.placement.units {
            if let Some(layout) = &layout {
                let Some(destination) = &planned_unit.primary_node else {
                    continue;
                };
                let current_owner = current_node
                    .placement
                    .unit(*unit_id)
                    .and_then(|unit| unit.primary_node.as_ref());
                let former_owner = match current_owner {
                    Some(owner) => owner.clone(),
                    None => layout.sources[0].1.clone(),
                };
                moves.push(PlannedOwnershipMove {
                    entity: identity.clone(),
                    unit: *unit_id,
                    former_owner,
                    destination: destination.clone(),
                    replicas: planned_unit.replica_nodes().into_iter().cloned().collect(),
                    promoted_replica: false,
                    input: PlannedOwnershipInput::IngestorUnits(layout.clone()),
                });
                continue;
            }
            let Some(current_unit) = current_node.placement.unit(*unit_id) else {
                continue;
            };
            let (Some(former_owner), Some(destination)) = (
                current_unit.primary_node.as_ref(),
                planned_unit.primary_node.as_ref(),
            ) else {
                continue;
            };
            if former_owner == destination {
                continue;
            }
            moves.push(PlannedOwnershipMove {
                entity: identity.clone(),
                unit: *unit_id,
                former_owner: former_owner.clone(),
                destination: destination.clone(),
                replicas: planned_unit.replica_nodes().into_iter().cloned().collect(),
                promoted_replica: current_unit.assigned_nodes.contains(destination),
                input: PlannedOwnershipInput::Unit,
            });
        }
    }
    moves.sort_by(|left, right| {
        (left.entity.clone(), left.unit).cmp(&(right.entity.clone(), right.unit))
    });
    moves
}

impl PlannedIngestorUnitLayout {
    /// The new layout of an ingestor whose instances change, with the owners its former instances
    /// hand over from. `None` for every other node, and for an ingestor one of whose former
    /// instances has no owner.
    fn between(current: PlacedNode<'_>, planned: PlacedNode<'_>) -> Option<StdArc<Self>> {
        let is_instanced = |placed: PlacedNode<'_>| {
            placed
                .placement
                .units
                .keys()
                .all(|unit| matches!(unit.kind(), nervix_models::UnitKind::Instance(_)))
        };
        let changes = planned.identity().kind == nervix_models::ModelKind::Ingestor
            && current
                .placement
                .units
                .keys()
                .ne(planned.placement.units.keys());
        if !changes || !is_instanced(current) || !is_instanced(planned) {
            return None;
        }
        let sources = current
            .placement
            .units
            .iter()
            .map(|(unit, placement)| placement.primary_node.clone().map(|owner| (*unit, owner)))
            .collect::<Option<Vec<_>>>()?;
        if sources.is_empty() {
            return None;
        }
        Some(StdArc::new(Self {
            sources,
            count: std::num::NonZeroU64::new(
                u64::try_from(planned.placement.units.len()).assured("unit counts fit u64"),
            )
            .verified("a scheduled ingestor has a nonempty instance layout"),
            schema_fingerprint: planned.node.schema_fingerprint,
            kafka_offsets: planned
                .node
                .ownership_state_components()
                .contains(&nervix_models::OwnershipStateComponent::KafkaOffsets),
        }))
    }
}

/// The identity of a move no run planned before: a UUID ordered by when it was made.
pub(in crate::application) fn new_move_id() -> MoveId {
    MoveId::from_u128(uuid_v7().as_u128())
}

pub(in crate::application) fn mark_complete_ownership_transitions(
    current: Option<&ScheduledDomain>,
    planned: &mut ScheduledDomain,
    id: MoveId,
) {
    let transition_id = id.transition_id();
    for moved in planned_ownership_moves(current, Some(planned)) {
        planned
            .placement
            .unit_mut(&NodeUnitRef::new(moved.entity, moved.unit))
            .verified("the moved unit exists in the target schedule")
            .ownership_transition = Some(OwnershipTransition {
            id: transition_id.clone(),
            source: moved.former_owner,
            destination: moved.destination,
            state_recovery: OwnershipStateRecoveryOutcome::Complete,
            resets: Vec::new(),
        });
    }
}

pub(in crate::application) fn format_planned_ownership_move(
    moved: &PlannedOwnershipMove,
) -> String {
    let replicas = if moved.replicas.is_empty() {
        "none".to_string()
    } else {
        moved.replicas.join(",")
    };
    let unit = moved.unit.status_field();
    format!(
        "- kind={} name={}{} from={} to={} replicas={} promoted_replica={}",
        moved.entity.kind.as_ref(),
        moved.entity.identifier.as_str(),
        unit,
        moved.former_owner,
        moved.destination,
        replicas,
        if moved.promoted_replica { "yes" } else { "no" }
    )
}

/// Ingestor units that an `ALTER` layout change removes or moves off their current primary node
/// (plus any ingestor units moved across nodes in the same batch). Disabling quiesce buffering on
/// these units before pausing surviving units lets them cleanly unsubscribe and drain into the
/// still-running graph while surviving units remain subscribed.
pub(in crate::application) fn departing_ingestor_units(
    current: Option<&ScheduledDomain>,
    planned: Option<&ScheduledDomain>,
) -> Vec<NodeUnitRef> {
    let (Some(current), Some(planned)) = (current, planned) else {
        return Vec::new();
    };
    let moves = planned_ownership_moves(Some(current), Some(planned));
    let has_ingestor_layout_change = moves
        .iter()
        .any(|moved| matches!(moved.input, PlannedOwnershipInput::IngestorUnits(_)));
    if !has_ingestor_layout_change {
        return Vec::new();
    }
    let mut departing = BTreeSet::new();
    for moved in &moves {
        match &moved.input {
            PlannedOwnershipInput::IngestorUnits(layout) => {
                let planned_node = planned.node(&moved.entity);
                for (unit, old_owner) in &layout.sources {
                    let stays_on_same_node = match planned_node {
                        Some(node) => match node.placement.unit(*unit) {
                            Some(placement) => placement.primary_node.as_ref() == Some(old_owner),
                            None => false,
                        },
                        None => false,
                    };
                    if !stays_on_same_node {
                        departing.insert(NodeUnitRef::new(moved.entity.clone(), *unit));
                    }
                }
            }
            PlannedOwnershipInput::Unit
                if moved.entity.kind == nervix_models::ModelKind::Ingestor =>
            {
                departing.insert(NodeUnitRef::new(moved.entity.clone(), moved.unit));
            }
            PlannedOwnershipInput::Unit => {}
        }
    }
    departing.into_iter().collect()
}

pub(in crate::application) fn planned_relocation_count(
    current: Option<&ScheduledDomain>,
    planned: Option<&ScheduledDomain>,
) -> usize {
    planned_ownership_moves(current, planned).len()
}

/// The gate that holds what the moves from `current` to `planned` hand over.
fn ownership_handoff_gate(
    current: &ScheduledDomain,
    planned: &ScheduledDomain,
    moves: &[PlannedOwnershipMove],
) -> EntityGatePlan {
    let moved = moves
        .iter()
        .map(|moved| NodeUnitRef::new(moved.entity.clone(), moved.unit));
    EntityGatePlan::for_ownership_handoff(Some(current), Some(planned), moved)
}

/// What a schedule that moves units as `planned` does from `current` depends on besides the units
/// it moves: the run of every node the handoff's gate holds something on, and of every node it
/// captures state on or prepares state on, the replicas of a regrouped ingestor's units included. A
/// run that ends takes the gate along, and the handoff can no longer be activated with it.
pub(in crate::application) fn planned_handoff_dependencies(
    current: Option<&ScheduledDomain>,
    planned: Option<&ScheduledDomain>,
) -> ChangeDependencies {
    let moves = planned_ownership_moves(current, planned);
    let mut dependencies = ChangeDependencies::default();
    if moves.is_empty() {
        return dependencies;
    }
    if let (Some(current), Some(planned)) = (current, planned) {
        let gate = ownership_handoff_gate(current, planned, &moves);
        dependencies.runs = ownership_handoff_gate_participants(
            current,
            planned,
            &gate.affected_entities(),
            gate.relays(),
        );
    }
    for moved in &moves {
        let used = moved
            .source_nodes()
            .into_iter()
            .chain(moved.preparation_nodes());
        dependencies.runs.extend(used.cloned());
    }
    dependencies
}

/// The change that moves units as `planned` does from where `inputs` found them, behind a planned
/// handoff of what they hold.
pub(in crate::application) fn planned_move_change(
    inputs: &DomainPlanningInputs,
    planned: &ScheduledDomain,
) -> DomainChange {
    let change = inputs.placement_change(Some(planned));
    let handoff = planned_handoff_dependencies(inputs.scheduled(), Some(planned));
    inputs.depending_on(change, &handoff)
}

fn planned_ownership_handoff_gate_purpose(moves: &[PlannedOwnershipMove]) -> EntityGatePurpose {
    // An ALTER that changes an ingestor's INSTANCES freezes unit state without overriding
    // surviving instances' ON QUIESCE mode; departing instances are already suspended by the
    // departing-units drain before surviving instances pause. Real node-to-node moves keep
    // EntityGatePurpose::OwnershipHandoff and ignore ON QUIESCE.
    if moves
        .iter()
        .any(|moved| matches!(moved.input, PlannedOwnershipInput::IngestorUnits(_)))
    {
        EntityGatePurpose::IngestorLayoutChange
    } else {
        EntityGatePurpose::OwnershipHandoff
    }
}

impl SessionServiceImpl {
    pub(super) async fn discard_local_forced_ownership_recovery(
        &self,
        preparation: RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<()> {
        self.observe_forced_recovery_round(&preparation.round).await;
        if preparation.destination != *self.inner.consensus.local_node_id() {
            self.inner
                .runtime
                .discard_forced_recovery_source(&preparation)
                .await?;
            return Ok(());
        }
        // A restarted destination can still hold the rejected incarnation's durable record.
        #[cfg(feature = "testing")]
        let domain = preparation.domain.clone();
        self.inner
            .runtime
            .discard_forced_recovery_preparation(preparation)
            .await?;
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .observe_forced_recovery_discard(&domain);
        Ok(())
    }

    /// Waits until this node observed the leadership of `round`, or a later one. A discard from a
    /// leadership this node has not observed yet is held until it has, which only this node's own
    /// consensus can announce, rather than refused and sent again.
    async fn observe_forced_recovery_round(&self, round: &ForcedOwnershipRecoveryRound) {
        // Subscribed before the read, so a leadership observed after it wakes the wait.
        let mut leadership = self.inner.consensus.subscribe_topology();
        loop {
            nervix_primitives::task::consume_budget().await;
            let observed = self.inner.consensus.current_leader_tenure();
            let origin = &round.coordination;
            if observed.is_some_and(|tenure| {
                round.leader_term < tenure.term()
                    || (round.leader_term == tenure.term()
                        && origin.coordinator() == tenure.leader_id())
            }) {
                return;
            }
            if !leadership.changed().await {
                // Consensus stopped with this node, whose stop ends the request.
                return std::future::pending().await;
            }
        }
    }

    /// Validates the captured request policy before the runtime's installation wait.
    pub(in crate::application) async fn prepare_local_forced_ownership_recovery(
        &self,
        request: RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation> {
        let budget = nervix_models::Setting::<nervix_models::ForcedRecoveryBudget>::new(
            request.recovery_budget.as_duration(),
            &(),
        )
        .change_context(OwnershipHandoffError::Participant(
            "the captured forced-recovery budget is invalid".to_owned(),
        ))?;
        let deadline = nervix_primitives::time::Instant::now() + *budget.value();
        if request.destination != *self.inner.consensus.local_node_id() {
            self.inner
                .runtime
                .prepare_forced_recovery_source(&request, deadline)
                .await?;
            return Ok(nervix_interconnect::ForcedOwnershipRecoveryPreparation {
                state_recovery: OwnershipStateRecoveryOutcome::Unverified,
                resets: Vec::new(),
            });
        }
        SessionServiceImpl::verify_ownership_handoff_node_incarnation(
            &self.available_node_incarnations().await,
            &request.destination,
            request.destination_incarnation,
            "destination",
        )?;
        self.inner
            .runtime
            .prepare_forced_ownership_recovery(request, deadline)
            .await
    }

    /// The members the cluster still counts on to run their work.
    ///
    /// Scheduling and failover count on exactly these, so every leader-orchestrated hold must too:
    /// a member left out of a hold while it keeps its work could admit more of it. A member that
    /// is recorded lost and answers no probe cannot answer a gate request either, and contacting it
    /// would only wait out the gate's deadline before the hold fails.
    pub(in crate::application) async fn available_node_ids(&self) -> Vec<ClusterNodeName> {
        self.member_runs().await.members().cloned().collect()
    }

    /// The current run of every member the cluster still counts on.
    pub(in crate::application) async fn available_node_incarnations(
        &self,
    ) -> BTreeMap<ClusterNodeName, ClusterNodeIncarnation> {
        self.member_runs().await.incarnations()
    }

    pub(in crate::application) fn verify_ownership_handoff_node_incarnation(
        current: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
        node: &ClusterNodeName,
        expected: ClusterNodeIncarnation,
        role: &str,
    ) -> OwnershipHandoffResult<()> {
        let Some(actual) = current.get(node) else {
            return Err(OwnershipHandoffError::participant(format!(
                "{role} node '{node}' is unavailable during ownership handoff"
            )));
        };
        if *actual != expected {
            return Err(OwnershipHandoffError::participant(format!(
                "{role} node '{node}' changed process incarnation during ownership handoff"
            )));
        }
        Ok(())
    }

    async fn verify_planned_ownership_handoff_incarnations(
        &self,
        handoff: &PlannedOwnershipHandoff,
    ) -> OwnershipHandoffResult<()> {
        let current = self.available_node_incarnations().await;
        for moved in &handoff.moves {
            for (node, role) in moved
                .source_nodes()
                .into_iter()
                .map(|node| (node, "source"))
                .chain(
                    moved
                        .preparation_nodes()
                        .into_iter()
                        .map(|node| (node, "destination")),
                )
            {
                nervix_primitives::task::consume_budget().await;
                let expected = *handoff
                    .node_incarnations
                    .get(node)
                    .verified("every handoff participant has a bound incarnation");
                Self::verify_ownership_handoff_node_incarnation(&current, node, expected, role)?;
            }
        }
        Ok(())
    }

    pub(in crate::application) async fn begin_planned_ownership_handoff(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
        plan: MovePlan<'_>,
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        self.begin_planned_ownership_handoff_with_gate(
            domain, current, planned, plan, None, None, None,
        )
        .await
    }

    /// Gives a stopping node's one planned move its own bound within the node's drain budget.
    /// Preparation takes at most four fifths; activation keeps the rest of the same bound.
    pub(in crate::application) async fn begin_shutdown_ownership_handoff(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
        plan: MovePlan<'_>,
        budget: Duration,
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        self.begin_planned_ownership_handoff_with_gate(
            domain,
            current,
            planned,
            plan,
            None,
            None,
            Some(budget),
        )
        .await
    }

    pub(in crate::application) async fn begin_planned_ownership_handoff_with_exact_gate(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
        plan: MovePlan<'_>,
        gate: &EntityGatePlan,
        impact: Option<(
            &TransactionStepImpactRecorder,
            nervix_models::PauseRequirement,
        )>,
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        self.begin_planned_ownership_handoff_with_gate(
            domain,
            current,
            planned,
            plan,
            Some(gate),
            impact,
            None,
        )
        .await
    }

    /// Makes `change`, which switches `handoff`'s move when there is one, and then only under the
    /// leadership that runs the move.
    pub(in crate::application) async fn change_schedule_of_planned_move(
        &self,
        handoff: Option<&PlannedOwnershipHandoff>,
        change: DomainChange,
        mutation: Option<&DomainMutationLease>,
    ) -> error_stack::Result<(), ConsensusError> {
        match handoff {
            Some(handoff) => {
                self.inner
                    .consensus
                    .change_domain_schedule_of_planned_move(
                        handoff.tenure(),
                        handoff.switching(change),
                        mutation,
                    )
                    .await
            }
            None => {
                self.inner
                    .consensus
                    .change_domain_schedule(change, mutation)
                    .await
            }
        }
    }

    /// The part every unit of a move takes in it: each unit of the current schedule the move moves
    /// or reads, which its begin records, and each unit it places on a destination, which its
    /// switch records.
    fn move_parts(
        id: MoveId,
        current: &ScheduledDomain,
        origin: Option<&nervix_models::CommandExecutionReference>,
        generation: impl Fn(&NodeUnitRef) -> Option<nervix_models::RecordGeneration>,
        moves: &[PlannedOwnershipMove],
        node_incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Option<MoveParts> {
        let run = |node: &ClusterNodeName| {
            Some(NodeRun {
                node: node.clone(),
                incarnation: *node_incarnations.get(node)?,
            })
        };
        let origin = origin.cloned();
        let mut parts = MoveParts::default();
        for moved in moves {
            let target = NodeUnitRef::new(moved.entity.clone(), moved.unit);
            let unit_move = UnitMove {
                id,
                kind: MoveKind::Planned,
                source: run(&moved.former_owner)?,
                destination: Some(run(&moved.destination)?),
                planned_against: generation(&target),
                origin: origin.clone(),
            };
            if current.placement.unit(&target).is_some() {
                parts.begun.insert(target.clone(), unit_move.clone());
            }
            parts.switched.insert(target, unit_move);
            // A regrouped reader's moves read every unit of its old layout, which the switch takes
            // away or places anew.
            if let PlannedOwnershipInput::IngestorUnits(layout) = &moved.input {
                for (unit, owner) in &layout.sources {
                    let source = NodeUnitRef::new(moved.entity.clone(), *unit);
                    if parts.begun.contains_key(&source) {
                        continue;
                    }
                    let unit_move = UnitMove {
                        id,
                        kind: MoveKind::Planned,
                        source: run(owner)?,
                        destination: None,
                        planned_against: generation(&source),
                        origin: origin.clone(),
                    };
                    parts.begun.insert(source, unit_move);
                }
            }
        }
        Some(parts)
    }

    /// The revision that began move `id`, when a run continues it: the record holds the move in
    /// `domain`, not yet switched, with exactly the units `parts` moves, from and to the same runs
    /// and against the same records. Nothing when the move is not recorded, so the run begins it. A
    /// recorded move the run plans differently is refused, since its units cannot take part in two
    /// moves.
    fn recorded_begin_to_continue(
        &self,
        domain: &DomainName,
        id: MoveId,
        parts: &MoveParts,
    ) -> Result<Option<u64>, Report<DomainAlterError>> {
        let recorded = self.inner.consensus.recorded_moves();
        let Some(record) = recorded.moves.get(id) else {
            return Ok(None);
        };
        if &record.domain == domain
            && record.phase == MovePhase::Preparing
            && record.units == parts.begun
        {
            return Ok(Some(record.begun_at));
        }
        Err(Report::new(DomainAlterError::EntityGate {
            domain: domain.clone(),
            operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
            reason: format!(
                "move '{id}' is recorded otherwise than this run plans it, so it cannot continue \
                 it"
            ),
        }))
    }

    /// Ends, under `tenure`, every move that the command executing under `origin` asked for in
    /// `domain`, that has not switched and that holds a unit `parts` begins: an earlier run of the
    /// command left it, and the command's plan no longer continues it.
    async fn end_moves_the_command_left(
        &self,
        domain: &DomainName,
        tenure: &LeaderTenure,
        origin: Option<&nervix_models::CommandExecutionReference>,
        parts: &MoveParts,
    ) -> Result<(), Report<DomainAlterError>> {
        let Some(origin) = origin else {
            return Ok(());
        };
        let recorded = self.inner.consensus.recorded_moves();
        let mut left = Vec::new();
        for (id, record) in recorded.moves.asked_moves(origin) {
            if &record.domain != domain || record.phase != MovePhase::Preparing {
                continue;
            }
            let overlaps = parts
                .begun
                .keys()
                .any(|unit| record.units.contains_key(unit));
            if overlaps {
                left.push(id);
            }
        }
        for id in left {
            nervix_primitives::task::consume_budget().await;
            self.end_recorded_move(tenure, domain, id, MovePhase::Preparing)
                .await
                .change_context_lazy(|| DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                    reason: format!(
                        "failed to end move '{id}', which an earlier run of the command left"
                    ),
                })?;
        }
        Ok(())
    }

    /// The recorded move a run of the command executing under `origin` continues when it plans
    /// `planned` from `current` in `domain`: one the command asked for that has not switched and
    /// moves exactly the units this plan moves, from and to the same runs. Its identity names the
    /// planned ownership transitions, so the switch the run records is that move's.
    pub(in crate::application) async fn continued_move(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: &ScheduledDomain,
        origin: Option<&nervix_models::CommandExecutionReference>,
    ) -> Option<MoveId> {
        let origin = origin?;
        let current = current?;
        let moves = planned_ownership_moves(Some(current), Some(planned));
        if moves.is_empty() {
            return None;
        }
        let recorded = self.inner.consensus.recorded_moves();
        let asked = recorded.moves.asked_moves(origin);
        if asked.is_empty() {
            return None;
        }
        let node_incarnations = self.available_node_incarnations().await;
        for (id, record) in asked {
            if &record.domain != domain || record.phase != MovePhase::Preparing {
                continue;
            }
            let Some(parts) = Self::move_parts(
                id,
                current,
                Some(origin),
                |unit| {
                    let unit_move = record.units.get(unit)?;
                    unit_move.planned_against
                },
                &moves,
                &node_incarnations,
            ) else {
                continue;
            };
            if parts.begun == record.units {
                return Some(id);
            }
        }
        None
    }

    /// Names the ownership transitions `planned` writes for the units it moves from `current` in
    /// `domain`: after the move a run of `origin`'s command continues, or after a new move.
    pub(in crate::application) async fn mark_move_transitions(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: &mut ScheduledDomain,
        origin: Option<&nervix_models::CommandExecutionReference>,
    ) {
        let id = match self.continued_move(domain, current, planned, origin).await {
            Some(id) => id,
            None => new_move_id(),
        };
        mark_complete_ownership_transitions(current, planned, id);
    }

    /// Records the begin of move `parts`, under `plan`'s mutation and its reads and only while
    /// `tenure` leads, and answers the revision that recorded it.
    async fn record_move_begin(
        &self,
        domain: &DomainName,
        tenure: &LeaderTenure,
        plan: MovePlan<'_>,
        parts: &MoveParts,
    ) -> Result<u64, Report<DomainAlterError>> {
        let moves = parts
            .begun
            .iter()
            .map(|(unit, unit_move)| (unit.clone(), MoveWrite::Begin(Box::new(unit_move.clone()))))
            .collect();
        let begin = DomainChange {
            reads: plan.change.reads.clone(),
            writes: DomainWrites {
                models: ModelsWrite::Keep,
                units: BTreeMap::new(),
                moves,
            },
        };
        let recorded = match plan.writer {
            MoveWriter::Mutation(mutation) => {
                self.inner
                    .consensus
                    .begin_recorded_move(tenure, begin, mutation)
                    .await
            }
            MoveWriter::PartitionTopology => {
                self.inner
                    .consensus
                    .update_partition_topology(tenure.clone(), begin)
                    .await
            }
        };
        match recorded {
            Ok(revision) => Ok(revision),
            // The write's own report beneath this context says why it was not recorded.
            Err(error) => Err(error.change_context(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "failed to record the move".to_owned(),
            })),
        }
    }

    /// Ends `handoff`'s move without switching it, once the move can no longer be switched by
    /// anything this node proposed: its source keeps every unit, and every copy goes as the nodes
    /// apply the end. A move a write may still switch is left to the executor, which finishes it if
    /// it switched and ends it if it did not.
    ///
    /// Only this run writes the move's switch, so once it gives the move up before any such write,
    /// the move can only end. When its end cannot be recorded, as when a stopping leader has lost
    /// its quorum, this node ends the hold it keeps for the move at once, so its own work, the save
    /// of a stopping node included, does not wait for a record no leader can write meanwhile.
    /// Every other node ends its hold once it applies the end the next leader records.
    async fn end_unswitched_move(
        &self,
        handoff: &mut PlannedOwnershipHandoff,
        commit: PlannedMoveCommit,
    ) {
        if commit == PlannedMoveCommit::MayBeRecorded {
            debug!(
                domain = handoff.gate.domain.as_str(),
                move_id = %handoff.step.id,
                "a write that switches the move may still be recorded; the executor takes it over"
            );
            return;
        }
        let domain = handoff.gate.domain.clone();
        match self
            .end_recorded_move(
                &handoff.tenure,
                &domain,
                handoff.step.id,
                MovePhase::Preparing,
            )
            .await
        {
            Ok(Some(revision)) => handoff.gate.settle_at(revision),
            Ok(None) => {}
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    move_id = %handoff.step.id,
                    error = %format_args!("{error:#}"),
                    "the end of a move that did not switch is left to the executor; this node \
                     ends its own hold"
                );
                let held_for = nervix_models::GateOperation::Move(handoff.step.clone());
                if let Err(error) = self
                    .release_local_entity_gate(&held_for, &domain, None)
                    .await
                {
                    warn!(
                        domain = domain.as_str(),
                        move_id = %handoff.step.id,
                        error = %format_args!("{error:#}"),
                        "failed to end this node's hold of a move it gave up"
                    );
                }
            }
        }
    }

    /// The leadership under which this node coordinates a planned move of `domain`. Only the leader
    /// coordinates one, and the move is committed only under this leadership.
    fn planned_move_leadership(
        &self,
        domain: &DomainName,
    ) -> Result<LeaderTenure, Report<DomainAlterError>> {
        let local = self.inner.consensus.local_node_id();
        match self.inner.consensus.current_leader_tenure() {
            Some(tenure) if tenure.leader_id() == local => Ok(tenure),
            Some(_) | None => Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "this node does not lead the cluster, so it cannot coordinate a planned \
                         move"
                    .to_string(),
            })),
        }
    }

    /// The move whose switch writes the ownership transition under which `planned` places every
    /// unit of `moves`, `first` among them: one transition, named by one move, from each unit's
    /// former owner to its destination and carrying its state complete. Refuses a planned schedule
    /// that leaves a moved unit without that transition.
    fn planned_move_id(
        domain: &DomainName,
        planned: &ScheduledDomain,
        first: &PlannedOwnershipMove,
        moves: &[PlannedOwnershipMove],
    ) -> Result<MoveId, Report<DomainAlterError>> {
        let refused = |reason: String| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason,
            })
        };
        let planned_transition = |moved: &PlannedOwnershipMove| {
            planned
                .placement
                .unit(&NodeUnitRef::new(moved.entity.clone(), moved.unit))
                .verified("every ownership move was derived from the planned schedule")
                .ownership_transition
                .as_ref()
        };
        let Some(first_transition) = planned_transition(first) else {
            return Err(refused(
                "planned schedule does not identify its ownership handoff transition".to_owned(),
            ));
        };
        let Some(move_id) = MoveId::of_transition(&first_transition.id) else {
            return Err(refused(
                "planned schedule does not name its ownership handoff transition by a move"
                    .to_owned(),
            ));
        };
        for moved in moves {
            let Some(transition) = planned_transition(moved) else {
                return Err(refused(format!(
                    "planned {} '{}' does not identify its ownership handoff transition",
                    moved.entity.kind.as_str(),
                    moved.entity.identifier.as_str()
                )));
            };
            let consistent = move_id.names(transition)
                && transition.source == moved.former_owner
                && transition.destination == moved.destination
                && transition.state_recovery == OwnershipStateRecoveryOutcome::Complete
                && transition.resets.is_empty();
            if !consistent {
                return Err(refused(format!(
                    "planned {} '{}' has an inconsistent ownership handoff transition",
                    moved.entity.kind.as_str(),
                    moved.entity.identifier.as_str()
                )));
            }
        }
        Ok(move_id)
    }

    /// Grows a planned move's hold to each of its later scopes in turn, each once the moved units
    /// the scopes before it hold drained, so a relay a unit the move leaves alone writes into closes
    /// only once nothing the move waits for depends on that unit any more.
    async fn drain_later_hold_scopes(
        &self,
        later: LaterHoldScopes<'_>,
    ) -> Result<(), Report<DomainAlterError>> {
        let LaterHoldScopes {
            domain,
            current,
            planned,
            scopes,
            former_owners,
            carriers,
            engagement_order,
            preparation_deadline,
            handoff,
        } = later;
        let gate_purpose = handoff.gate.purpose();
        for scope in scopes {
            nervix_primitives::task::consume_budget().await;
            let scope_participants = ownership_handoff_gate_participants(
                current,
                planned,
                &scope.targets().entities(),
                scope.relays(),
            );
            let extended = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::timeout_at(
                    preparation_deadline,
                    self.extend_cluster_ownership_gate(
                        &mut handoff.gate,
                        ClusterEntityGateScope {
                            domain,
                            relays: scope.relays(),
                            targets: scope.targets(),
                            purpose: gate_purpose,
                            holder: GateHolder::Move(&handoff.step),
                            participants: EntityGateParticipants::AvailableAmong(
                                &scope_participants,
                            ),
                            required_live_nodes: former_owners,
                            carriers,
                            engagement_order,
                        },
                        preparation_deadline,
                    ),
                )
            )
            .await;
            match extended {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(Report::new(DomainAlterError::EntityGate {
                        domain: domain.clone(),
                        operation: gate_purpose.operation_name(),
                        reason: "timed out growing the ownership-handoff gate to its next scope"
                            .to_string(),
                    }));
                }
            }
            handoff.gate.drains_as(scope.drain());
            self.wait_for_cluster_entity_drain(
                &handoff.gate,
                scope.relays(),
                scope.targets(),
                gate_purpose,
                former_owners,
                preparation_deadline,
            )
            .await?;
        }
        Ok(())
    }

    /// Resolves once this node no longer leads under `tenure`, as far as it observes: another
    /// leadership followed it, or this node stopped observing the leadership.
    pub(in crate::application) async fn leadership_ended(&self, tenure: &LeaderTenure) {
        let mut topology = self.inner.consensus.subscribe_topology();
        topology.changed_tenure(Some(tenure)).await;
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "each requester passes its own subset of these, and the begin reads them all"
    )]
    async fn begin_planned_ownership_handoff_with_gate(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
        plan: MovePlan<'_>,
        gate: Option<&EntityGatePlan>,
        impact: Option<(
            &TransactionStepImpactRecorder,
            nervix_models::PauseRequirement,
        )>,
        shutdown_budget: Option<Duration>,
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        let moves = planned_ownership_moves(current, planned);
        if moves.is_empty() {
            return Ok(None);
        }
        let tenure = self.planned_move_leadership(domain)?;
        let current = current
            .verified("an ownership move can only be derived from a current domain schedule");
        let planned = planned
            .verified("an ownership move can only be derived from a planned domain schedule");
        let first_move = moves
            .first()
            .verified("the empty ownership move set returned before planning a handoff");
        let move_id = Self::planned_move_id(domain, planned, first_move, &moves)?;
        let node_incarnations = self.available_node_incarnations().await;
        Self::require_planned_move_participants(domain, &moves, &node_incarnations)?;
        let origin = plan.origin();
        let Some(parts) = Self::move_parts(
            move_id,
            current,
            origin.as_ref(),
            |unit| plan.change.reads.unit_generation(unit),
            &moves,
            &node_incarnations,
        ) else {
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "a node the move leaves or takes is unavailable before ownership handoff"
                    .to_string(),
            }));
        };
        // The run is registered before the move is recorded, so the executor never takes over a
        // move this node is about to run.
        let Some(run) = self.begin_move_run(move_id) else {
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: format!("move '{move_id}' already runs on this node"),
            }));
        };
        // A run of the command that asked for a move that has not switched continues it under
        // this leadership: it names the move's begin in its steps and records no second begin.
        let recorded_at = match self.recorded_begin_to_continue(domain, move_id, &parts) {
            Ok(Some(begun_at)) => begun_at,
            Ok(None) => {
                self.end_moves_the_command_left(domain, &tenure, origin.as_ref(), &parts)
                    .await?;
                self.record_move_begin(domain, &tenure, plan, &parts)
                    .await?
            }
            Err(error) => return Err(error),
        };
        let step = MoveStep {
            id: move_id,
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at,
        };
        let computed_gate;
        let gate_plan = match gate {
            Some(gate) => gate,
            None => {
                computed_gate = ownership_handoff_gate(current, planned, &moves);
                &computed_gate
            }
        };
        let affected_entities = gate_plan.affected_entities();
        let participants = ownership_handoff_gate_participants(
            current,
            planned,
            &affected_entities,
            gate_plan.relays(),
        );
        // A moved node that delivers into a relay the hold fences, because a node the move leaves
        // alone writes into it too, drains before that relay closes. The move keeps one hold, which
        // its record ends, so the hold grows phase by phase rather than taking a hold per phase,
        // and a unit the move leaves alone between moved units still delivers what they sent it.
        let scopes = gate_plan
            .hold_order(Some(current))
            .growing_scopes(gate_plan.relays(), gate_plan.targets());
        let (first_scope, later_scopes) = scopes
            .split_first()
            .assured("a move's growing hold ends with its whole scope");
        let first_participants = ownership_handoff_gate_participants(
            current,
            planned,
            &first_scope.targets().entities(),
            first_scope.relays(),
        );
        let former_owners = moves
            .iter()
            .flat_map(|moved| moved.source_nodes().into_iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let started_at = nervix_primitives::time::Instant::now();
        let phase_budget = self.inner.runtime.entity_gate_deadline();
        // A stopping node's move has, as a whole, the budget its node's shutdown timeout leaves it:
        // its preparation may take all of it, within the gate's own deadline, and its activation
        // ends with it. Neither phase keeps a share of that budget for the other.
        let preparation_budget = match shutdown_budget {
            Some(budget) => budget.min(phase_budget),
            None => phase_budget,
        };
        let preparation_deadline = started_at.checked_add(preparation_budget).ok_or_else(|| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "ownership handoff preparation deadline exceeds the runtime instant range"
                    .to_string(),
            })
        })?;
        let activation_deadline = match shutdown_budget {
            Some(budget) => started_at.checked_add(budget),
            None => preparation_deadline.checked_add(phase_budget),
        }
        .ok_or_else(|| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "ownership handoff activation deadline exceeds the runtime instant range"
                    .to_string(),
            })
        })?;
        // The hold waits until the records of every moved ingestor are finished, and a node that
        // takes no other part in the move can hold them.
        let carriers = gate_plan.record_carriers(Some(current));
        // The nodes that own none of the relays the hold fences engage first.
        let engagement_order = gate_plan.engagement_order(Some(current));
        let handoff_purpose = planned_ownership_handoff_gate_purpose(&moves);
        let engagement = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                preparation_deadline,
                self.engage_cluster_entity_gates(
                    ClusterEntityGateScope {
                        domain,
                        relays: first_scope.relays(),
                        targets: first_scope.targets(),
                        purpose: handoff_purpose,
                        holder: GateHolder::Move(&step),
                        participants: EntityGateParticipants::AvailableAmong(&first_participants),
                        required_live_nodes: &former_owners,
                        carriers: &carriers,
                        engagement_order: &engagement_order,
                    },
                    preparation_deadline,
                    impact.clone(),
                ),
            )
        );
        // A participant answers only the node it sees leading, and waits for that. A coordinator
        // whose leadership ended leaves the recorded move to the executor of the next leader, so
        // no participant waits for it.
        let gate = nervix_primitives::select! {
            biased;
            engaged = engagement => engaged,
            () = self.leadership_ended(&tenure) => {
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: handoff_purpose.operation_name(),
                    reason: "this node stopped leading the cluster before every participant held \
                             the planned move"
                        .to_string(),
                }));
            }
        };
        let gate = match gate {
            Ok(Ok(gate)) => gate,
            Ok(Err(error)) => {
                self.end_move_before_its_holds(domain, &tenure, move_id)
                    .await;
                return Err(error);
            }
            Err(_) => {
                self.end_move_before_its_holds(domain, &tenure, move_id)
                    .await;
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: handoff_purpose.operation_name(),
                    reason: "timed out preparing the ownership-handoff gate".to_string(),
                }));
            }
        };
        #[cfg(feature = "testing")]
        self.inner.runtime.pause_entity_gate_if_armed(domain).await;
        let mut handoff = PlannedOwnershipHandoff {
            step,
            switched: parts.switched,
            node_incarnations,
            participants,
            attempts: BTreeMap::new(),
            gate,
            tenure,
            moves,
            started_at,
            preparation_deadline,
            activation_deadline,
            activation_bound: match shutdown_budget {
                Some(_) => ActivationBound::WholeMove,
                None => ActivationBound::AfterCommit(phase_budget),
            },
            run,
        };
        handoff.gate.drains_as(first_scope.drain());
        if let Err(error) = self
            .wait_for_cluster_entity_drain(
                &handoff.gate,
                first_scope.relays(),
                first_scope.targets(),
                handoff_purpose,
                &former_owners,
                preparation_deadline,
            )
            .await
        {
            self.abort_planned_ownership_handoff(
                handoff,
                impact.as_ref().map(|(impact, _)| *impact),
                PlannedMoveCommit::NotRecorded,
            )
            .await;
            return Err(error);
        }
        if let Err(error) = self
            .drain_later_hold_scopes(LaterHoldScopes {
                domain,
                current,
                planned,
                scopes: later_scopes,
                former_owners: &former_owners,
                carriers: &carriers,
                engagement_order: &engagement_order,
                preparation_deadline,
                handoff: &mut handoff,
            })
            .await
        {
            self.abort_planned_ownership_handoff(
                handoff,
                impact.as_ref().map(|(impact, _)| *impact),
                PlannedMoveCommit::NotRecorded,
            )
            .await;
            return Err(error);
        }
        if let Err(error) = self
            .prepare_and_confirm_planned_handoff(
                domain,
                &mut handoff,
                impact.as_ref().map(|(impact, _)| *impact),
            )
            .await
        {
            self.abort_planned_ownership_handoff(
                handoff,
                impact.as_ref().map(|(impact, _)| *impact),
                PlannedMoveCommit::NotRecorded,
            )
            .await;
            return Err(error);
        }
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_commit_if_armed(domain)
            .await;
        Ok(Some(handoff))
    }

    /// Refuses a planned move whose source or preparation nodes are unavailable before its hold
    /// begins.
    fn require_planned_move_participants(
        domain: &DomainName,
        moves: &[PlannedOwnershipMove],
        node_incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> Result<(), Report<DomainAlterError>> {
        if let Some(source) = moves
            .iter()
            .flat_map(PlannedOwnershipMove::source_nodes)
            .find(|source| !node_incarnations.contains_key(*source))
        {
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: format!(
                    "former owner '{}' is unavailable before ownership handoff",
                    source
                ),
            }));
        }
        if let Some(destination) = moves
            .iter()
            .flat_map(PlannedOwnershipMove::preparation_nodes)
            .find(|destination| !node_incarnations.contains_key(*destination))
        {
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: format!(
                    "destination node '{}' is unavailable before ownership handoff",
                    destination
                ),
            }));
        }
        Ok(())
    }

    /// Prepares, verifies incarnations for, and confirms every move of `handoff`. Aborts the
    /// unswitched handoff and records its failure when any of those steps fails.
    async fn prepare_and_confirm_planned_handoff(
        &self,
        domain: &DomainName,
        handoff: &mut PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> Result<(), Report<DomainAlterError>> {
        let scope = PlannedHandoffRequestScope {
            step: &handoff.step,
            domain,
            node_incarnations: &handoff.node_incarnations,
            preparation_deadline: handoff.preparation_deadline,
        };
        let mut attempts = BTreeMap::new();
        // Erase the preparation future behind `dyn Future + Send` so callers such as
        // `Application::run` do not fold the full storage-capture async stack into one
        // `Send` evaluation (which otherwise overflows rustc's default recursion limit).
        let prepared: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), Report<DomainAlterError>>> + Send + '_>,
        > = Box::pin(self.prepare_planned_ownership_moves(&scope, &mut attempts, &handoff.moves));
        let prepared = prepared.await;
        handoff.attempts = attempts;
        if let Err(error) = prepared {
            if let (Some(impact), Some(attempt)) = (impact, handoff.gate.impact_attempt()) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    error.to_string(),
                );
            }
            return Err(error);
        }
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_after_preparation_if_armed(domain)
            .await;
        if let Err(reason) = self
            .verify_planned_ownership_handoff_incarnations(handoff)
            .await
        {
            if let (Some(impact), Some(attempt)) = (impact, handoff.gate.impact_attempt()) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    reason.to_string(),
                );
            }
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: reason.to_string(),
            }));
        }
        if let Err(reason) = self.confirm_planned_ownership_handoff(handoff).await {
            if let (Some(impact), Some(attempt)) = (impact, handoff.gate.impact_attempt()) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    reason.to_string(),
                );
            }
            // The typed cause stays beneath the gate failure, so a coordinator that plans the
            // move again can read a destination's terminating refusal from it.
            let message = reason.to_string();
            return Err(reason.change_context(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: message,
            }));
        }
        Ok(())
    }

    /// Refuses to become a new placement destination once this process incarnation advertised that
    /// it is terminating.
    ///
    /// A coordinator plans from its own gossip view, which can still show this incarnation as
    /// eligible after it advertised, as when peers stop in the same moment. This incarnation's own
    /// advertisement is authoritative, so a destination checks it before it validates the request.
    async fn refuse_handoff_destination_while_terminating(&self) -> OwnershipHandoffResult<()> {
        if !self.inner.cluster.local_incarnation_is_terminating().await {
            return Ok(());
        }
        Err(Report::new(OwnershipHandoffError::DestinationTerminating {
            node: self.inner.consensus.local_node_id().clone(),
        }))
    }

    fn verify_handoff_preparation_sources(
        request: &RemotePrepareOwnershipHandoffStateRequest,
        placement: &NodePlacement,
        incarnations: &BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    ) -> OwnershipHandoffResult<()> {
        let (recipient, incarnation) = request.recipient();
        Self::verify_ownership_handoff_node_incarnation(
            incarnations,
            recipient,
            incarnation,
            "recipient",
        )?;
        let sources = match &request.input {
            nervix_interconnect::OwnershipHandoffInput::Unit(_) => {
                vec![(request.unit, &request.source)]
            }
            nervix_interconnect::OwnershipHandoffInput::IngestorUnits {
                selection,
                sources,
                ..
            } => {
                let units = sources
                    .iter()
                    .map(|source| source.unit)
                    .collect::<BTreeSet<_>>();
                if request.entity.kind != nervix_models::ModelKind::Ingestor
                    || selection.unit != request.unit
                    || !matches!(selection.unit.kind(), nervix_models::UnitKind::Instance(index) if index < selection.count.get())
                    || units.len() != sources.len()
                    || units != placement.units.keys().copied().collect()
                    || !sources.iter().any(|source| source.node == request.source)
                {
                    return Err(OwnershipHandoffError::participant(
                        "intake source inventory does not match the committed layout",
                    ));
                }
                for source in sources {
                    Self::verify_ownership_handoff_node_incarnation(
                        incarnations,
                        &source.node,
                        source.incarnation,
                        "source",
                    )?;
                }
                sources
                    .iter()
                    .map(|source| (source.unit, &source.node))
                    .collect()
            }
        };
        for (unit, source) in sources {
            if placement
                .unit(unit)
                .and_then(|unit| unit.primary_node.as_ref())
                != Some(source)
            {
                return Err(OwnershipHandoffError::participant(format!(
                    "{} '{}'{} is no longer owned by source node '{}'",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    unit.label_suffix(),
                    source,
                )));
            }
        }
        Ok(())
    }

    async fn prepare_ownership_handoff_state(
        &self,
        request: RemotePrepareOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        if request.recipient().0 == self.inner.consensus.local_node_id() {
            self.refuse_handoff_destination_while_terminating().await?;
        }
        let current_incarnations = self.available_node_incarnations().await;
        Self::verify_ownership_handoff_node_incarnation(
            &current_incarnations,
            &request.source,
            request.source_incarnation,
            "source",
        )?;
        Self::verify_ownership_handoff_node_incarnation(
            &current_incarnations,
            &request.destination,
            request.destination_incarnation,
            "destination",
        )?;
        let scheduled = self
            .scheduled_model_node(
                &request.domain,
                request.entity.kind,
                request.entity.identifier.clone(),
            )
            .await
            .ok_or_else(|| {
                OwnershipHandoffError::schedule(format!(
                    "{} '{}' is absent from the committed schedule",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str()
                ))
            })?;
        Self::verify_handoff_preparation_sources(
            &request,
            &scheduled.placement,
            &current_incarnations,
        )?;
        if request.recipient().0 == self.inner.consensus.local_node_id() {
            self.require_recorded_move_step(&request.step, &request.domain, Some(&request.entity))
                .await?;
            let _operation = self.inner.ownership_handoff_operations.lock().await;
            return self
                .inner
                .runtime
                .prepare_ownership_handoff_state(request)
                .await;
        }
        let destination = request.recipient().0.clone();
        let response = self
            .inner
            .interconnect
            .request(&destination, request)
            .await
            .map_err(|error| OwnershipHandoffError::transport(error.to_string()))?;
        response.map_err(OwnershipHandoffError::of_remote_rejection)
    }

    /// Confirms every prepared move of `handoff`, the moves at the same time. A confirmation only
    /// checks what its node holds, so the first failure ends the step at once.
    async fn confirm_planned_ownership_handoff(
        &self,
        handoff: &PlannedOwnershipHandoff,
    ) -> OwnershipHandoffResult<()> {
        let mut confirmations = FuturesUnordered::new();
        for moved in &handoff.moves {
            confirmations.push(self.confirm_planned_ownership_move(handoff, moved));
        }
        while let Some(confirmation) = confirmations.next().await {
            nervix_primitives::task::consume_budget().await;
            confirmation?;
        }
        Ok(())
    }

    /// Confirms one prepared move: on every node that holds one of its source units, then on its
    /// destination.
    async fn confirm_planned_ownership_move(
        &self,
        handoff: &PlannedOwnershipHandoff,
        moved: &PlannedOwnershipMove,
    ) -> OwnershipHandoffResult<()> {
        let request = RemoteConfirmOwnershipHandoffStateRequest {
            step: handoff.step.clone(),
            source: moved.former_owner.clone(),
            destination: moved.destination.clone(),
            source_incarnation: *handoff
                .node_incarnations
                .get(&moved.former_owner)
                .verified("every planned former owner has a bound incarnation"),
            destination_incarnation: *handoff
                .node_incarnations
                .get(&moved.destination)
                .verified("every planned destination has a bound incarnation"),
            domain: handoff.gate.domain.clone(),
            unit: moved.unit,
            entity: moved.entity.clone(),
            participant: nervix_interconnect::OwnershipHandoffParticipant::Destination,
        };
        let sources = match &moved.input {
            PlannedOwnershipInput::Unit => vec![(moved.unit, moved.former_owner.clone())],
            PlannedOwnershipInput::IngestorUnits(layout) => layout.sources.clone(),
        };
        let mut grouped = BTreeMap::<ClusterNodeName, Vec<Unit>>::new();
        for (unit, node) in sources {
            grouped.entry(node).or_default().push(unit);
        }
        for (node, units) in grouped {
            nervix_primitives::task::consume_budget().await;
            let mut confirmation = request.clone();
            confirmation.participant = nervix_interconnect::OwnershipHandoffParticipant::Source {
                incarnation: *handoff
                    .node_incarnations
                    .get(&node)
                    .verified("every source has a bound incarnation"),
                node: node.clone(),
                units,
            };
            self.confirm_ownership_handoff_on_node(
                &node,
                confirmation,
                handoff.preparation_deadline,
            )
            .await?;
        }
        nervix_primitives::task::consume_budget().await;
        self.confirm_ownership_handoff_on_node(
            &moved.destination,
            request,
            handoff.preparation_deadline,
        )
        .await?;
        Ok(())
    }

    async fn confirm_ownership_handoff_on_node(
        &self,
        node: &ClusterNodeName,
        request: RemoteConfirmOwnershipHandoffStateRequest,
        deadline: nervix_primitives::time::Instant,
    ) -> OwnershipHandoffResult<()> {
        let confirmation = async {
            if node == self.inner.consensus.local_node_id() {
                return self.confirm_local_ownership_handoff_state(request).await;
            }
            // The confirmation goes again whenever the link to the participant can carry it. A
            // participant out of the live set is waited for until it returns, and committed
            // membership dropping it ends the confirmation; the preparation's deadline bounds both.
            let presence = CommittedMember {
                node,
                transport: &self.inner.interconnect,
                consensus: &self.inner.consensus,
            };
            let owed = owed_request::deliver(&presence, &self.inner.drain_support_shutdown, || {
                self.send_ownership_handoff_confirmation_round(node, &request)
            })
            .await;
            match owed {
                Owed::Answered(answer) => {
                    answer.map_err(OwnershipHandoffError::of_remote_rejection)
                }
                Owed::MemberLeft => Err(OwnershipHandoffError::participant(format!(
                    "participant node '{node}' left the cluster before it confirmed the ownership \
                     handoff"
                ))),
                Owed::Ended(error) => Err(error.change_context(OwnershipHandoffError::Transport(
                    "ownership handoff confirmation".to_owned(),
                ))),
                Owed::Stopped => Err(OwnershipHandoffError::transport(
                    "this node stopped while it confirmed the ownership handoff",
                )),
            }
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, confirmation)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(OwnershipHandoffError::deadline(format!(
                "timed out confirming ownership handoff participant node '{node}'"
            ))),
        }
    }

    /// One round of a confirmation: it goes again whenever the link to `node` can carry it, until
    /// the participant answers it or the live set no longer lists it.
    async fn send_ownership_handoff_confirmation_round(
        &self,
        node: &ClusterNodeName,
        request: &RemoteConfirmOwnershipHandoffStateRequest,
    ) -> owed_request::Sent<
        nervix_interconnect::OwnershipHandoffResponse<()>,
        Report<nervix_interconnect::RequestError>,
    > {
        let answer = self
            .inner
            .interconnect
            .retry::<RemoteConfirmOwnershipHandoffStateRequest>(node)
            .until_answered(|| {
                #[cfg(feature = "testing")]
                if let Some(broken) = self.inner.runtime.fault_injection().take_link_break(
                    node,
                    crate::fault_injection::LinkBreakRequest::OwnershipHandoffConfirmation,
                ) {
                    self.inner
                        .interconnect
                        .break_link_on_next_request_for_test::<RemoteConfirmOwnershipHandoffStateRequest>(
                            node.clone(),
                            broken,
                        );
                }
                self.inner.interconnect.request(node, request.clone())
            })
            .await;
        match answer {
            Ok(answer) => owed_request::Sent::Answered(answer),
            Err(error) => {
                if let Some(RetryEnd::MemberLeft) = RetryEnd::of(&error) {
                    debug!(
                        %node,
                        error = %format_args!("{error:#}"),
                        "an ownership handoff confirmation waits for its participant to return to \
                         the live set"
                    );
                    return owed_request::Sent::MemberOut;
                }
                owed_request::Sent::Ended(error)
            }
        }
    }

    pub(in crate::application) async fn confirm_local_ownership_handoff_state(
        &self,
        request: RemoteConfirmOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let local_node = self.inner.consensus.local_node_id();
        if let nervix_interconnect::OwnershipHandoffParticipant::Source {
            node,
            incarnation,
            units,
        } = &request.participant
        {
            if local_node != node || units.is_empty() {
                return Err(OwnershipHandoffError::participant(
                    "source confirmation reached the wrong node or names no source units",
                ));
            }
            Self::verify_ownership_handoff_node_incarnation(
                &self.available_node_incarnations().await,
                local_node,
                *incarnation,
                "source",
            )?;
            self.require_recorded_move_step(&request.step, &request.domain, Some(&request.entity))
                .await?;
            let schedule = self.inner.consensus.current_schedule().await;
            let current = schedule.domain(&request.domain).ok_or_else(|| {
                OwnershipHandoffError::schedule(format!(
                    "domain '{}' has no committed schedule while confirming ownership handoff",
                    request.domain.as_str()
                ))
            })?;
            let scheduled = current.node(&request.entity).ok_or_else(|| {
                OwnershipHandoffError::schedule(format!(
                    "{} '{}' is absent from the ownership handoff base schedule",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str()
                ))
            })?;
            let entity = nervix_models::DomainNodeRef::node_in(
                request.domain.clone(),
                request.entity.kind,
                request.entity.identifier.clone(),
            );
            for unit in units {
                if !scheduled
                    .placement
                    .unit(*unit)
                    .is_some_and(|unit| unit.is_primary_on(node))
                {
                    return Err(OwnershipHandoffError::participant(format!(
                        "{} '{}'{} is no longer owned by source node '{}'",
                        request.entity.kind.as_str(),
                        request.entity.identifier.as_str(),
                        unit.label_suffix(),
                        node,
                    )));
                }
                if !self.inner.runtime.ownership_handoff_unit_is_frozen_by(
                    &nervix_models::DomainNodeUnitRef::new(entity.clone(), *unit),
                    &nervix_models::GateOperation::Move(request.step.clone()),
                ) {
                    return Err(OwnershipHandoffError::participant(format!(
                        "source node '{}' no longer holds the ownership handoff freeze",
                        node,
                    )));
                }
            }
            return Ok(());
        }
        if local_node == &request.destination {
            // A move prepared before this incarnation advertised that it is terminating still
            // reaches it here, so the destination refuses it once more before the move commits.
            self.refuse_handoff_destination_while_terminating().await?;
            Self::verify_ownership_handoff_node_incarnation(
                &self.available_node_incarnations().await,
                local_node,
                request.destination_incarnation,
                "destination",
            )?;
            self.require_recorded_move_step(&request.step, &request.domain, Some(&request.entity))
                .await?;
            return self
                .inner
                .runtime
                .verify_ownership_handoff_preparation(&request);
        }
        Err(OwnershipHandoffError::participant(format!(
            "ownership handoff confirmation names nodes '{}' and '{}' but reached '{}'",
            request.source, request.destination, local_node
        )))
    }

    pub(in crate::application) fn register_prepare_ownership_handoff_handler(
        &self,
        interconnect: &Transport,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let service = self.clone();
        interconnect.register_handler::<RemotePrepareOwnershipHandoffStateRequest, _, _>(
            move |_context, request| {
                let service = service.clone();
                async move {
                    #[cfg(feature = "testing")]
                    let response_pause_domain = request.domain.clone();
                    let result: OwnershipHandoffResult<_> = async {
                        if request.recipient().0 != service.inner.consensus.local_node_id() {
                            return Err(OwnershipHandoffError::participant(format!(
                                "ownership handoff for {} '{}' targets node '{}' but reached '{}'",
                                request.entity.kind.as_str(),
                                request.entity.identifier.as_str(),
                                request.destination,
                                service.inner.consensus.local_node_id()
                            )));
                        }
                        service
                            .refuse_handoff_destination_while_terminating()
                            .await?;
                        let current_incarnations = service.available_node_incarnations().await;
                        Self::verify_ownership_handoff_node_incarnation(
                            &current_incarnations,
                            &request.source,
                            request.source_incarnation,
                            "source",
                        )?;
                        Self::verify_ownership_handoff_node_incarnation(
                            &current_incarnations,
                            &request.destination,
                            request.destination_incarnation,
                            "destination",
                        )?;
                        service
                            .prepare_control_request_domain(&request.domain)
                            .await
                            .map_err(|failure| {
                                OwnershipHandoffError::schedule(failure.to_string())
                            })?;
                        let scheduled = service
                            .scheduled_model_node(
                                &request.domain,
                                request.entity.kind,
                                request.entity.identifier.clone(),
                            )
                            .await
                            .ok_or_else(|| {
                                OwnershipHandoffError::schedule(format!(
                                    "{} '{}' is absent from the committed schedule",
                                    request.entity.kind.as_str(),
                                    request.entity.identifier.as_str()
                                ))
                            })?;
                        Self::verify_handoff_preparation_sources(
                            &request,
                            &scheduled.placement,
                            &current_incarnations,
                        )?;
                        service
                            .require_recorded_move_step(
                                &request.step,
                                &request.domain,
                                Some(&request.entity),
                            )
                            .await?;
                        let _operation = service.inner.ownership_handoff_operations.lock().await;
                        service
                            .inner
                            .runtime
                            .prepare_ownership_handoff_state(request)
                            .await
                    }
                    .await;
                    #[cfg(feature = "testing")]
                    if result.is_ok() {
                        service
                            .inner
                            .runtime
                            .pause_ownership_handoff_prepare_response_if_armed(
                                &response_pause_domain,
                            )
                            .await;
                    }
                    match result {
                        Ok(()) => Ok(()),
                        Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                    }
                }
            },
        )
    }

    /// Gives up a planned move whose switch was not recorded, as far as this node knows.
    ///
    /// A move that can no longer switch ends without switching: its source keeps its units, every
    /// copy goes as the nodes apply the end, and each hold ends once its node applied it. A move a
    /// write may still switch keeps its holds and copies: the executor takes it over and finishes it
    /// if it switched or ends it if it did not, so its source never moves past the state the move
    /// copies while the switch may be recorded.
    pub(in crate::application) async fn abort_planned_ownership_handoff(
        &self,
        mut handoff: PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
        commit: PlannedMoveCommit,
    ) {
        self.end_unswitched_move(&mut handoff, commit).await;
        let PlannedOwnershipHandoff { gate, run, .. } = handoff;
        self.release_cluster_entity_gates_recording(gate, impact)
            .await;
        drop(run);
    }

    /// Ends move `id` after its gate failed to engage on every participant: no participant took a
    /// hold up, and each hold that did engage ends once its node applies the end.
    async fn end_move_before_its_holds(
        &self,
        domain: &DomainName,
        tenure: &LeaderTenure,
        id: MoveId,
    ) {
        if let Err(error) = self
            .end_recorded_move(tenure, domain, id, MovePhase::Preparing)
            .await
        {
            debug!(
                domain = domain.as_str(),
                move_id = %id,
                error = %format_args!("{error:#}"),
                "the end of a move whose gate did not engage is left to the executor"
            );
        }
    }
}

mod activation;
mod fingerprints;
mod preparation;
mod preparation_discard;

#[cfg(test)]
#[path = "ownership_handoff_tests.rs"]
mod tests;
