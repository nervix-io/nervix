//! Moving a runtime entity's owned state from one node to another without losing it.
//!
//! Layer: control plane.
//!
//! - **Owns.** The planned handoff, the incarnations it is valid for, the nodes its hold fences,
//!   the capture, prepare, confirm, activate and finish steps, and the forced recovery when a
//!   source node is gone.
//! - **Depends on.** The interconnect to drive each step, the entity gate to hold the entity, and
//!   the revision barrier to wait for the hold's participants.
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
use futures_util::{StreamExt, stream::FuturesUnordered};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{
    ConsensusError, ConsensusTransactionError, DomainChange, DomainMutationLease,
    DomainPlanningInputs, LeaderTenure, LeadershipObservation,
};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    ConfirmOwnershipHandoffStateRequest as RemoteConfirmOwnershipHandoffStateRequest,
    DiscardForcedOwnershipRecoveryRequest,
    DiscardOwnershipHandoffStateRequest as RemoteDiscardOwnershipHandoffStateRequest,
    EntityGatePurpose, ForcedOwnershipRecoveryRound, HandlerRegistrationError,
    PrepareForcedOwnershipRecoveryRequest as RemotePrepareForcedOwnershipRecoveryRequest,
    PrepareOwnershipHandoffStateRequest as RemotePrepareOwnershipHandoffStateRequest,
    ReconcileOwnershipHandoffPreparationsRequest as RemoteReconcileOwnershipHandoffPreparationsRequest,
    Transport,
};
use nervix_models::{
    ChangeDependencies, ClusterNodeIncarnation, ClusterNodeName, CoordinationIdentity, DomainName,
    NodePlacement, NodeRef, NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipStateReset,
    OwnershipStateResetCause, OwnershipTransition, PlacedNode, ScheduledDomain, ScheduledNode,
    Unit,
};
use nervix_primitives::{sync::StdArc, time::sleep};
use tracing::{debug, info, warn};

use super::{
    completion::{
        ApplicationRevisionParticipants, ApplicationRevisionPhase, wait_for_application_revision,
    },
    domain_lifecycle::DomainAlterError,
    entity_gate::{
        ClusterEntityGate, ClusterEntityGateScope, EntityGateParticipants, HoldSettlement,
    },
    session_service::SessionServiceImpl,
    transaction::TransactionStepImpactRecorder,
};
use crate::{
    registry::{
        EntityGatePlan, OwnershipFingerprints, PlannedClusterRevision,
        ownership_handoff_gate_participants,
    },
    runtime::{OwnershipHandoffError, OwnershipHandoffResult, Runtime},
};

fn ownership_fingerprints(
    scheduled: &ScheduledDomain,
) -> OwnershipHandoffResult<OwnershipFingerprints<'_>> {
    OwnershipFingerprints::of(scheduled)
        .map_err(|error| OwnershipHandoffError::schedule(format!("{error:#}")))
}

/// What the preparation of one unit is fenced by: the unit's ownership before its move commits and
/// after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnitHandoffFingerprints {
    base: [u8; 32],
    target: [u8; 32],
}

/// What the preparation of every unit a handoff moves or reads is fenced by.
#[derive(Debug, Clone)]
struct HandoffFingerprints {
    units: BTreeMap<NodeUnitRef, UnitHandoffFingerprints>,
}

impl HandoffFingerprints {
    fn of(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
    ) -> OwnershipHandoffResult<Self> {
        let current = ownership_fingerprints(current)?;
        let planned = ownership_fingerprints(planned)?;
        let mut units = BTreeMap::new();
        for moved in moves {
            let mut read = vec![NodeUnitRef::new(moved.entity.clone(), moved.unit)];
            match &moved.input {
                PlannedOwnershipInput::Unit => {}
                PlannedOwnershipInput::IngestorUnits(layout) => {
                    for (unit, _) in &layout.sources {
                        read.push(NodeUnitRef::new(moved.entity.clone(), *unit));
                    }
                }
            }
            for unit in read {
                let fingerprints = UnitHandoffFingerprints {
                    base: current.base(&unit),
                    target: planned.target(&unit),
                };
                units.insert(unit, fingerprints);
            }
        }
        Ok(Self { units })
    }

    fn of_unit(&self, entity: &NodeRef, unit: Unit) -> UnitHandoffFingerprints {
        *self
            .units
            .get(&NodeUnitRef::new(entity.clone(), unit))
            .verified("a handoff fingerprints every unit its moves name before it prepares any")
    }
}

pub(in crate::application) struct PlannedOwnershipHandoff {
    operation_id: String,
    fingerprints: HandoffFingerprints,
    node_incarnations: BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    /// The nodes on which the base or the target schedule runs part of the moved unit's boundary,
    /// live or not when the hold was planned.
    participants: BTreeSet<ClusterNodeName>,
    preparations: ClusterOwnershipHandoffPreparations,
    gate: ClusterEntityGate,
    /// The leadership that holds the move: the only one under which it may be committed.
    tenure: LeaderTenure,
    pub(in crate::application) moves: Vec<PlannedOwnershipMove>,
    pub(in crate::application) started_at: nervix_primitives::time::Instant,
    preparation_deadline: nervix_primitives::time::Instant,
    /// How long the command waits for the destinations to activate before it answers; the hold
    /// itself has no limit.
    activation_deadline: nervix_primitives::time::Instant,
    activation_bound: ActivationBound,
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
    /// The leadership that holds the move, which the schedule write that commits it carries.
    pub(in crate::application) const fn tenure(&self) -> &LeaderTenure {
        &self.tenure
    }

    /// Records that the schedule of the move may be proposed from now on, so nothing ends the hold
    /// before what became of it is settled.
    fn mark_proposed(&mut self) {
        self.preparations.mark_publication_may_be_in_flight();
        self.gate
            .settle(HoldSettlement::Proposed(self.tenure.clone()));
    }

    /// Records that the schedule of the move is committed at `revision` or before it, so a
    /// participant ends its hold only once it runs what is committed there.
    fn mark_committed(&mut self, revision: u64) {
        self.gate.settle(HoldSettlement::SettledAt(revision));
        if let ActivationBound::AfterCommit(phase) = self.activation_bound
            && let Some(deadline) = nervix_primitives::time::Instant::now().checked_add(phase)
        {
            self.activation_deadline = deadline;
        }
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
    coordination: &'a CoordinationIdentity,
    operation_id: &'a str,
    domain: &'a DomainName,
    node_incarnations: &'a BTreeMap<ClusterNodeName, ClusterNodeIncarnation>,
    fingerprints: &'a HandoffFingerprints,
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
        let fingerprints = self.fingerprints.of_unit(&moved.entity, moved.unit);
        RemotePrepareOwnershipHandoffStateRequest {
            coordination: self.coordination.clone(),
            operation_id: self.operation_id.to_string(),
            source: moved.former_owner.clone(),
            destination: moved.destination.clone(),
            source_incarnation: self.incarnation(&moved.former_owner),
            destination_incarnation: self.incarnation(&moved.destination),
            domain: self.domain.clone(),
            unit: moved.unit,
            entity: moved.entity.clone(),
            base_schedule_fingerprint: fingerprints.base,
            target_schedule_fingerprint: fingerprints.target,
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

struct ClusterOwnershipHandoffPreparations {
    coordination: CoordinationIdentity,
    operation_id: String,
    domain: DomainName,
    attempts: BTreeMap<NodeUnitRef, AttemptedOwnershipHandoffMove>,
    publication_may_be_in_flight: bool,
    cleanup_owner: Option<SessionServiceImpl>,
}

#[derive(Clone)]
struct AttemptedOwnershipHandoffMove {
    moved: PlannedOwnershipMove,
    input_checkpoint_count: usize,
    /// The ownership of the moved unit once its move commits.
    target_fingerprint: [u8; 32],
}

struct PendingOwnershipHandoffPreparationCleanup {
    coordination: CoordinationIdentity,
    operation_id: String,
    domain: DomainName,
    attempts: BTreeMap<NodeUnitRef, AttemptedOwnershipHandoffMove>,
    publication_may_be_in_flight: bool,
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
        target_nodes: &BTreeSet<ClusterNodeName>,
        assignment_slots: usize,
        ordered_candidates: impl IntoIterator<Item = &'a ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        let former_owner_is_live = live_nodes.contains(unavailable_node_id);
        let former_owner_differs_from_target = unavailable_node_id != target;
        let retain_former_owner = self.retains_former_owner_as_replica()
            && former_owner_is_live
            && former_owner_differs_from_target;

        let mut assigned_nodes = vec![target.clone()];
        if retain_former_owner {
            assigned_nodes.push(unavailable_node_id.clone());
        }

        for candidate in ordered_candidates {
            let candidate_is_target_eligible = target_nodes.contains(candidate);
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
        let resets = if state_recovery == OwnershipStateRecoveryOutcome::Reset {
            node.ownership_state_components()
                .into_iter()
                .map(|component| OwnershipStateReset {
                    component,
                    cause: OwnershipStateResetCause::MissingCheckpoint,
                })
                .collect()
        } else {
            Vec::new()
        };
        OwnershipTransition {
            id: uuid::Uuid::now_v7().to_string(),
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

    /// Whether `scheduled`, with the ownership `fingerprints` of its units, holds this move as the
    /// handoff `operation_id` planned it.
    fn belongs_to_committed_transition(
        &self,
        scheduled: &ScheduledDomain,
        fingerprints: &OwnershipFingerprints<'_>,
        operation_id: &str,
        target_fingerprint: [u8; 32],
    ) -> bool {
        let moved = NodeUnitRef::new(self.entity.clone(), self.unit);
        if fingerprints.target(&moved) != target_fingerprint {
            return false;
        }
        let Some(unit) = scheduled.placement.unit(&moved) else {
            return false;
        };
        if unit.primary_node.as_ref() != Some(&self.destination) {
            return false;
        }
        let Some(transition) = unit.ownership_transition.as_ref() else {
            return false;
        };
        transition.id == operation_id
            && transition.source == self.former_owner
            && transition.destination == self.destination
            && transition.state_recovery == OwnershipStateRecoveryOutcome::Complete
            && transition.resets.is_empty()
    }
}

impl ClusterOwnershipHandoffPreparations {
    fn new(
        service: &SessionServiceImpl,
        coordination: CoordinationIdentity,
        operation_id: String,
        domain: &DomainName,
    ) -> Self {
        Self {
            coordination,
            operation_id,
            domain: domain.clone(),
            attempts: BTreeMap::new(),
            publication_may_be_in_flight: false,
            cleanup_owner: Some(service.clone()),
        }
    }

    /// Records the destination before its prepare RPC can persist anything. A missing response is
    /// therefore cleanup work, just like a successful response.
    fn record_attempt(
        &mut self,
        moved: &PlannedOwnershipMove,
        input_checkpoint_count: usize,
        target_fingerprint: [u8; 32],
    ) {
        self.attempts.insert(
            NodeUnitRef::new(moved.entity.clone(), moved.unit),
            AttemptedOwnershipHandoffMove {
                moved: moved.clone(),
                input_checkpoint_count,
                target_fingerprint,
            },
        );
    }

    fn mark_discarded(&mut self, moved: &PlannedOwnershipMove) {
        self.attempts
            .remove(&NodeUnitRef::new(moved.entity.clone(), moved.unit));
    }

    fn mark_publication_may_be_in_flight(&mut self) {
        self.publication_may_be_in_flight = true;
    }

    fn require_discard(&mut self) {
        self.publication_may_be_in_flight = false;
    }

    fn schedule_remaining_cleanup(&mut self) {
        if self.attempts.is_empty() {
            self.cleanup_owner = None;
            return;
        }
        let Some(owner) = self.cleanup_owner.take() else {
            return;
        };
        owner.schedule_ownership_handoff_preparation_cleanup(
            PendingOwnershipHandoffPreparationCleanup {
                coordination: self.coordination.clone(),
                operation_id: self.operation_id.clone(),
                domain: self.domain.clone(),
                attempts: std::mem::take(&mut self.attempts),
                publication_may_be_in_flight: self.publication_may_be_in_flight,
            },
        );
    }
}

impl Drop for ClusterOwnershipHandoffPreparations {
    fn drop(&mut self) {
        self.schedule_remaining_cleanup();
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

/// Retains every request that might have reached a destination. A decision that is refused
/// before publication, or rejected by the commit fence, owns their cleanup.
pub(super) struct ForcedRecoveryPreparations<'a> {
    service: &'a SessionServiceImpl,
    round: ForcedOwnershipRecoveryRound,
    attempts: Vec<RemotePrepareForcedOwnershipRecoveryRequest>,
    publication_may_be_applied: bool,
}

impl<'a> ForcedRecoveryPreparations<'a> {
    pub(super) fn new(
        service: &'a SessionServiceImpl,
        round: ForcedOwnershipRecoveryRound,
    ) -> Self {
        Self {
            service,
            round,
            attempts: Vec::new(),
            publication_may_be_applied: false,
        }
    }

    pub(super) fn begin_publication(&mut self) {
        self.publication_may_be_applied = true;
    }

    pub(super) fn reject_publication(&mut self) {
        self.publication_may_be_applied = false;
    }
}

impl Drop for ForcedRecoveryPreparations<'_> {
    fn drop(&mut self) {
        if self.publication_may_be_applied || self.attempts.is_empty() {
            return;
        }
        let service = self.service.clone();
        let attempts = std::mem::take(&mut self.attempts);
        self.service.inner.service_tasks.spawn(async move {
            let retry_interval = service
                .inner
                .operational
                .control_plane
                .entity_gate_release_retry_interval();
            let mut pending = FuturesUnordered::new();
            for preparation in attempts {
                let service = &service;
                pending.push(async move {
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        match service
                            .discard_forced_recovery_on_destination(&preparation)
                            .await
                        {
                            Ok(()) => return,
                            Err(error) => debug!(
                                domain = preparation.domain.as_str(),
                                destination = %preparation.destination,
                                operation_id = preparation.operation_id,
                                error = %format_args!("{error:#}"),
                                "forced recovery preparation discard remains pending"
                            ),
                        }
                        sleep(retry_interval).await;
                    }
                });
            }
            let cleanup = async { while pending.next().await.is_some() {} };
            service
                .inner
                .drain_support_shutdown
                .run_until_cancelled(cleanup)
                .await;
        });
    }
}

/// Whether a forced recovery's schedule may be published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum ForcedRecoveryReadiness {
    /// Every move prepared, or recreates what its destination could not recover.
    Ready,
    /// A move's budget passed while the nodes its preparation waited for still lived. Publishing
    /// would reset state a live replica holds, so the schedule waits for the next scheduling pass,
    /// which prepares the recovery again.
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
        let fingerprints = match HandoffFingerprints::of(current, target, &moves) {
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
                attempts.attempts.push(request.clone());
            }
            preparations.push(async move {
                let result = match request {
                    Some(request) => {
                        let deadline =
                            nervix_primitives::time::Instant::now() + self.recovery_budget;
                        let preparation = async {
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
                                Err(error) => {
                                    let failure = match error.current_context() {
                                        nervix_interconnect::RequestError::DeadlinePassed {
                                            ..
                                        } => OwnershipHandoffError::BudgetPassed,
                                        _ => OwnershipHandoffError::Transport(
                                            "forced-recovery preparation".to_owned(),
                                        ),
                                    };
                                    return Err(error.change_context(failure));
                                }
                            };
                            response.map_err(OwnershipHandoffError::of_remote_rejection)
                        };
                        match nervix_primitives::time::timeout_at(deadline, preparation).await {
                            Ok(result) => result,
                            Err(_) => Err(Report::new(OwnershipHandoffError::BudgetPassed)),
                        }
                    }
                    None => Err(OwnershipHandoffError::participant(format!(
                        "destination node '{}' has no live process incarnation",
                        moved.destination
                    ))),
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
                        "forced ownership recovery reached its budget before its destination \
                         prepared; the next scheduling pass prepares it again"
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
            Self::mark_reset(target, &moved, uuid::Uuid::now_v7().to_string(), cause);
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
            .map(|component| OwnershipStateReset { component, cause })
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
) {
    let Some(current) = current else {
        return;
    };
    let live_nodes = live_nodes.iter().collect::<BTreeSet<_>>();
    for (identity, planned_placement) in planned.placement.nodes_mut() {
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
            if former_owner == &destination
                || replica_slots < 2
                || !live_nodes.contains(former_owner)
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

pub(in crate::application) fn mark_complete_ownership_transitions(
    current: Option<&ScheduledDomain>,
    planned: &mut ScheduledDomain,
) {
    let transition_id = uuid::Uuid::now_v7().to_string();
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

impl SessionServiceImpl {
    async fn discard_forced_recovery_on_destination(
        &self,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<()> {
        if preparation.destination == *self.inner.consensus.local_node_id() {
            return self
                .discard_local_forced_ownership_recovery(preparation.clone())
                .await;
        }
        self.inner
            .interconnect
            .request(
                &preparation.destination,
                DiscardForcedOwnershipRecoveryRequest {
                    preparation: preparation.clone(),
                },
            )
            .await
            .map_err(|error| {
                error.change_context(OwnershipHandoffError::Transport(
                    "forced-recovery discard".to_owned(),
                ))
            })?
            .map_err(OwnershipHandoffError::of_remote_rejection)
    }

    pub(super) async fn discard_local_forced_ownership_recovery(
        &self,
        preparation: RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<()> {
        if preparation.destination != *self.inner.consensus.local_node_id() {
            return Err(OwnershipHandoffError::participant(
                "forced recovery discard reached a different destination node",
            ));
        }
        let observed_tenure = self.inner.consensus.current_leader_tenure();
        let origin = &preparation.round.coordination;
        if !observed_tenure.is_some_and(|tenure| {
            preparation.round.leader_term < tenure.term()
                || (preparation.round.leader_term == tenure.term()
                    && origin.coordinator() == tenure.leader_id())
        }) {
            return Err(OwnershipHandoffError::participant(
                "forced recovery discard names a leadership term or leader the destination has \
                 not observed",
            ));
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

    /// Validates the captured request policy before the runtime's installation wait.
    pub(in crate::application) async fn prepare_local_forced_ownership_recovery(
        &self,
        request: RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation> {
        if request.destination != *self.inner.consensus.local_node_id() {
            return Err(OwnershipHandoffError::participant(format!(
                "forced ownership recovery for {} '{}' targets node '{}' but reached '{}'",
                request.entity.kind.as_str(),
                request.entity.identifier.as_str(),
                request.destination,
                self.inner.consensus.local_node_id()
            )));
        }
        SessionServiceImpl::verify_ownership_handoff_node_incarnation(
            &self.available_node_incarnations().await,
            &request.destination,
            request.destination_incarnation,
            "destination",
        )?;
        let budget = nervix_models::Setting::<nervix_models::ForcedRecoveryBudget>::new(
            request.recovery_budget.as_duration(),
            &(),
        )
        .change_context(OwnershipHandoffError::Participant(
            "the captured forced-recovery budget is invalid".to_owned(),
        ))?;
        let deadline = nervix_primitives::time::Instant::now() + *budget.value();
        self.inner
            .runtime
            .prepare_forced_ownership_recovery(request, deadline)
            .await
    }

    async fn release_failed_ownership_gate(
        &self,
        gate: ClusterEntityGate,
        impact: Option<&TransactionStepImpactRecorder>,
        reason: impl std::fmt::Display,
    ) {
        if let (Some(impact), Some(attempt)) = (impact, gate.impact_attempt()) {
            impact.fail(
                attempt,
                nervix_models::ImpactDiagnosticKind::Ownership,
                reason.to_string(),
            );
        }
        self.release_cluster_entity_gates_recording(gate, impact)
            .await;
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

    pub(in crate::application) async fn verify_ownership_handoff_coordinator(
        &self,
        coordination: &CoordinationIdentity,
    ) -> OwnershipHandoffResult<()> {
        let leader = self.inner.consensus.current_leader().await;
        if leader.as_ref() != Some(coordination.coordinator()) {
            return Err(OwnershipHandoffError::participant(format!(
                "coordination identity '{coordination}' was not issued by the current cluster \
                 leader"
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
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        self.begin_planned_ownership_handoff_with_gate(domain, current, planned, None, None, None)
            .await
    }

    /// Gives a stopping node's one planned move its own bound within the node's drain budget.
    /// Preparation takes at most four fifths; activation keeps the rest of the same bound.
    pub(in crate::application) async fn begin_shutdown_ownership_handoff(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
        budget: Duration,
    ) -> Result<Option<PlannedOwnershipHandoff>, Report<DomainAlterError>> {
        self.begin_planned_ownership_handoff_with_gate(
            domain,
            current,
            planned,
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
            Some(gate),
            impact,
            None,
        )
        .await
    }

    /// Makes `change`, which commits `handoff`'s move when there is one, and then only under the
    /// leadership that holds the move.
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
                    .change_domain_schedule_of_planned_move(handoff.tenure(), change, mutation)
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

    async fn begin_planned_ownership_handoff_with_gate(
        &self,
        domain: &DomainName,
        current: Option<&ScheduledDomain>,
        planned: Option<&ScheduledDomain>,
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
        let fingerprints = HandoffFingerprints::of(current, planned, &moves).map_err(|reason| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: reason.to_string(),
            })
        })?;
        let first_move = moves
            .first()
            .verified("the empty ownership move set returned before planning a handoff");
        let planned_transition = |moved: &PlannedOwnershipMove| {
            planned
                .placement
                .unit(&NodeUnitRef::new(moved.entity.clone(), moved.unit))
                .verified("every ownership move was derived from the planned schedule")
                .ownership_transition
                .as_ref()
        };
        let Some(first_transition) = planned_transition(first_move) else {
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "planned schedule does not identify its ownership handoff transition"
                    .to_string(),
            }));
        };
        let operation_id = first_transition.id.clone();
        for moved in &moves {
            let Some(transition) = planned_transition(moved) else {
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                    reason: format!(
                        "planned {} '{}' does not identify its ownership handoff transition",
                        moved.entity.kind.as_str(),
                        moved.entity.identifier.as_str()
                    ),
                }));
            };
            if transition.id != operation_id
                || transition.source != moved.former_owner
                || transition.destination != moved.destination
                || transition.state_recovery != OwnershipStateRecoveryOutcome::Complete
                || !transition.resets.is_empty()
            {
                return Err(Report::new(DomainAlterError::EntityGate {
                    domain: domain.clone(),
                    operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                    reason: format!(
                        "planned {} '{}' has an inconsistent ownership handoff transition",
                        moved.entity.kind.as_str(),
                        moved.entity.identifier.as_str()
                    ),
                }));
            }
        }
        let node_incarnations = self.available_node_incarnations().await;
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
        let computed_gate;
        let gate_plan = match gate {
            Some(gate) => gate,
            None => {
                computed_gate = ownership_handoff_gate(current, planned, &moves);
                &computed_gate
            }
        };
        let affected_entities = gate_plan.affected_entities();
        let targets = gate_plan.targets();
        let relays = gate_plan.relays();
        let participants =
            ownership_handoff_gate_participants(current, planned, &affected_entities, relays);
        let former_owners = moves
            .iter()
            .flat_map(|moved| moved.source_nodes().into_iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let started_at = nervix_primitives::time::Instant::now();
        let phase_budget = self.inner.runtime.entity_gate_deadline();
        let preparation_budget = match shutdown_budget {
            Some(budget) => (budget - budget / 5).min(phase_budget),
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
        let activation_budget = shutdown_budget
            .map(|budget| budget.min(phase_budget.checked_mul(2).unwrap_or(Duration::MAX)));
        let activation_deadline = match activation_budget {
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
        let gate = nervix_primitives::time::timeout_at(
            preparation_deadline,
            self.engage_cluster_entity_gates(
                ClusterEntityGateScope {
                    domain,
                    relays,
                    targets,
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    participants: EntityGateParticipants::AvailableAmong(&participants),
                },
                preparation_deadline,
                impact.clone(),
            ),
        )
        .await
        .map_err(|_| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: "timed out preparing the ownership-handoff gate".to_string(),
            })
        })??;
        let coordination = gate.coordination.clone();
        #[cfg(feature = "testing")]
        self.inner.runtime.pause_entity_gate_if_armed(domain).await;
        if let Err(error) = self
            .wait_for_cluster_entity_drain(
                &gate,
                relays,
                targets,
                EntityGatePurpose::OwnershipHandoff,
                &former_owners,
                preparation_deadline,
            )
            .await
        {
            self.release_failed_ownership_gate(
                gate,
                impact.as_ref().map(|(impact, _)| *impact),
                &error,
            )
            .await;
            return Err(error);
        }
        let mut preparations = ClusterOwnershipHandoffPreparations::new(
            self,
            coordination.clone(),
            operation_id.clone(),
            domain,
        );
        let scope = PlannedHandoffRequestScope {
            coordination: &coordination,
            operation_id: &operation_id,
            domain,
            node_incarnations: &node_incarnations,
            fingerprints: &fingerprints,
            preparation_deadline,
        };
        if let Err(error) = self
            .prepare_planned_ownership_moves(&scope, &mut preparations, &moves)
            .await
        {
            self.discard_attempted_ownership_handoff_preparations(&mut preparations)
                .await;
            self.release_failed_ownership_gate(
                gate,
                impact.as_ref().map(|(impact, _)| *impact),
                &error,
            )
            .await;
            return Err(error);
        }
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_after_preparation_if_armed(domain)
            .await;
        let mut handoff = PlannedOwnershipHandoff {
            operation_id,
            fingerprints,
            node_incarnations,
            participants,
            preparations,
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
        };
        if let Err(reason) = self
            .verify_planned_ownership_handoff_incarnations(&handoff)
            .await
        {
            if let (Some((impact, _)), Some(attempt)) =
                (impact.as_ref(), handoff.gate.impact_attempt())
            {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    reason.to_string(),
                );
            }
            self.abort_planned_ownership_handoff(
                handoff,
                impact.as_ref().map(|(impact, _)| *impact),
                PlannedMoveCommit::NotRecorded,
            )
            .await;
            return Err(Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: reason.to_string(),
            }));
        }
        if let Err(reason) = self.confirm_planned_ownership_handoff(&handoff).await {
            if let (Some((impact, _)), Some(attempt)) =
                (impact.as_ref(), handoff.gate.impact_attempt())
            {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    reason.to_string(),
                );
            }
            self.abort_planned_ownership_handoff(
                handoff,
                impact.as_ref().map(|(impact, _)| *impact),
                PlannedMoveCommit::NotRecorded,
            )
            .await;
            // The typed cause stays beneath the gate failure, so a coordinator that plans the
            // move again can read a destination's terminating refusal from it.
            let message = reason.to_string();
            return Err(reason.change_context(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: EntityGatePurpose::OwnershipHandoff.operation_name(),
                reason: message,
            }));
        }
        handoff.mark_proposed();
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_commit_if_armed(domain)
            .await;
        Ok(Some(handoff))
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
        self.verify_ownership_handoff_coordinator(&request.coordination)
            .await?;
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
            let _operation = self.inner.ownership_handoff_operations.lock().await;
            self.verify_ownership_handoff_coordinator(&request.coordination)
                .await?;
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
        let fingerprints = handoff.fingerprints.of_unit(&moved.entity, moved.unit);
        let request = RemoteConfirmOwnershipHandoffStateRequest {
            coordination: handoff.gate.coordination.clone(),
            operation_id: handoff.operation_id.clone(),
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
            base_schedule_fingerprint: fingerprints.base,
            target_schedule_fingerprint: fingerprints.target,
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
            loop {
                nervix_primitives::task::consume_budget().await;
                match self.inner.interconnect.request(node, request.clone()).await {
                    Ok(Ok(())) => return Ok(()),
                    Ok(Err(failure)) => {
                        return Err(OwnershipHandoffError::of_remote_rejection(failure));
                    }
                    Err(error) => {
                        debug!(
                            %node,
                            error = %format_args!("{error:#}"),
                            "ownership handoff participant confirmation is waiting for interconnect"
                        );
                        sleep(
                            self.inner
                                .operational
                                .control_plane
                                .entity_gate_release_retry_interval(),
                        )
                        .await;
                    }
                }
            }
        };
        match nervix_primitives::time::timeout_at(deadline, confirmation).await {
            Ok(result) => result,
            Err(_) => Err(OwnershipHandoffError::deadline(format!(
                "timed out confirming ownership handoff participant node '{node}'"
            ))),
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
            let schedule = self.inner.consensus.current_schedule().await;
            let current = schedule.domain(&request.domain).ok_or_else(|| {
                OwnershipHandoffError::schedule(format!(
                    "domain '{}' has no committed schedule while confirming ownership handoff",
                    request.domain.as_str()
                ))
            })?;
            let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
            if ownership_fingerprints(current)?.base(&moved) != request.base_schedule_fingerprint {
                return Err(OwnershipHandoffError::schedule(format!(
                    "domain '{}' changed the ownership of {} '{}'{} before ownership handoff \
                     publication",
                    request.domain.as_str(),
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.unit.label_suffix(),
                )));
            }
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
                    &request.coordination,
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

    async fn discard_ownership_handoff_preparation_on_node(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        moved: &PlannedOwnershipMove,
    ) -> OwnershipHandoffResult<()> {
        for node in moved.preparation_nodes() {
            self.discard_ownership_handoff_preparation_at(
                coordination,
                operation_id,
                domain,
                moved,
                node,
            )
            .await?;
        }
        Ok(())
    }

    async fn discard_ownership_handoff_preparation_at(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        moved: &PlannedOwnershipMove,
        node: &ClusterNodeName,
    ) -> OwnershipHandoffResult<()> {
        if node == self.inner.consensus.local_node_id() {
            return self
                .inner
                .runtime
                .discard_prepared_ownership_handoff_state(
                    coordination,
                    operation_id,
                    domain,
                    &moved.entity,
                    moved.unit,
                )
                .change_context(OwnershipHandoffError::Persistence);
        }
        self.inner
            .interconnect
            .request(
                node,
                RemoteDiscardOwnershipHandoffStateRequest {
                    coordination: coordination.clone(),
                    operation_id: operation_id.to_string(),
                    domain: domain.clone(),
                    unit: moved.unit,
                    entity: moved.entity.clone(),
                },
            )
            .await
            .map_err(|error| OwnershipHandoffError::transport(error.to_string()))?
            .map_err(|error| OwnershipHandoffError::participant(error.to_string()))
    }

    async fn discard_attempted_ownership_handoff_preparations(
        &self,
        preparations: &mut ClusterOwnershipHandoffPreparations,
    ) {
        preparations.require_discard();
        let attempts = preparations.attempts.values().cloned().collect::<Vec<_>>();
        for attempt in attempts {
            nervix_primitives::task::consume_budget().await;
            let moved = attempt.moved;
            match self
                .discard_ownership_handoff_preparation_on_node(
                    &preparations.coordination,
                    &preparations.operation_id,
                    &preparations.domain,
                    &moved,
                )
                .await
            {
                Ok(()) => preparations.mark_discarded(&moved),
                Err(error) => {
                    warn!(
                        domain = preparations.domain.as_str(),
                        destination = %moved.destination,
                        coordination = %preparations.coordination,
                        operation_id = preparations.operation_id,
                        error = %format_args!("{error:#}"),
                        "durable ownership handoff preparation discard remains pending"
                    );
                }
            }
        }
    }

    fn schedule_ownership_handoff_preparation_cleanup(
        &self,
        cleanup: PendingOwnershipHandoffPreparationCleanup,
    ) {
        let service = self.clone();
        self.inner.service_tasks.spawn(async move {
            service
                .retry_ownership_handoff_preparation_cleanup(cleanup)
                .await;
        });
    }

    async fn retry_ownership_handoff_preparation_cleanup(
        &self,
        mut cleanup: PendingOwnershipHandoffPreparationCleanup,
    ) {
        if cleanup.publication_may_be_in_flight {
            if self.inner.consensus.current_leader().await.as_ref()
                != Some(self.inner.consensus.local_node_id())
            {
                return;
            }
            let authority = match self.inner.interconnect.next_coordination_identity() {
                Ok(authority) => authority,
                Err(error) => {
                    warn!(
                        domain = cleanup.domain.as_str(),
                        coordination = %cleanup.coordination,
                        operation_id = cleanup.operation_id,
                        error = %format_args!("{error:#}"),
                        "could not allocate an authority for ambiguous ownership handoff cleanup"
                    );
                    return;
                }
            };
            if let Err(error) = self
                .inner
                .consensus
                .establish_ownership_handoff_reconciliation(authority)
                .await
            {
                debug!(
                    domain = cleanup.domain.as_str(),
                    coordination = %cleanup.coordination,
                    operation_id = cleanup.operation_id,
                    error = %format_args!("{error:#}"),
                    "ambiguous ownership handoff cleanup passed to the surviving authority"
                );
                return;
            }
            let schedule = self.inner.consensus.current_schedule().await;
            if let Some(scheduled) = schedule.domain(&cleanup.domain) {
                let fingerprints = match ownership_fingerprints(scheduled) {
                    Ok(fingerprints) => fingerprints,
                    Err(error) => {
                        warn!(
                            domain = cleanup.domain.as_str(),
                            coordination = %cleanup.coordination,
                            operation_id = cleanup.operation_id,
                            error = %format_args!("{error:#}"),
                            "could not classify an ambiguous durable ownership handoff preparation"
                        );
                        return;
                    }
                };
                let attempts = cleanup.attempts.values().cloned().collect::<Vec<_>>();
                for attempt in attempts {
                    nervix_primitives::task::consume_budget().await;
                    let moved = attempt.moved;
                    if moved.belongs_to_committed_transition(
                        scheduled,
                        &fingerprints,
                        &cleanup.operation_id,
                        attempt.target_fingerprint,
                    ) {
                        cleanup
                            .attempts
                            .remove(&NodeUnitRef::new(moved.entity.clone(), moved.unit));
                    }
                }
            }
            cleanup.publication_may_be_in_flight = false;
        }

        while !cleanup.attempts.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let attempts = cleanup.attempts.values().cloned().collect::<Vec<_>>();
            for attempt in attempts {
                nervix_primitives::task::consume_budget().await;
                let moved = attempt.moved;
                let result = nervix_primitives::select! {
                    _ = self.inner.drain_support_shutdown.cancelled() => return,
                    result = self.discard_ownership_handoff_preparation_on_node(
                        &cleanup.coordination,
                        &cleanup.operation_id,
                        &cleanup.domain,
                        &moved,
                    ) => result,
                };
                match result {
                    Ok(()) => {
                        cleanup
                            .attempts
                            .remove(&NodeUnitRef::new(moved.entity.clone(), moved.unit));
                    }
                    Err(error) => {
                        debug!(
                            domain = cleanup.domain.as_str(),
                            destination = %moved.destination,
                            coordination = %cleanup.coordination,
                            operation_id = cleanup.operation_id,
                            error = %format_args!("{error:#}"),
                            "durable ownership handoff preparation discard retry remains pending"
                        );
                    }
                }
            }
            if cleanup.attempts.is_empty() {
                return;
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                _ = sleep(self.inner.operational.control_plane.entity_gate_release_retry_interval()) => {}
            }
        }
    }

    pub(in crate::application) async fn reconcile_local_ownership_handoff_preparations(
        &self,
        request: &RemoteReconcileOwnershipHandoffPreparationsRequest,
    ) -> OwnershipHandoffResult<u64> {
        let mut applied = self.inner.consensus.subscribe_applied();
        while self.inner.consensus.current_revision().await < request.authoritative_revision {
            nervix_primitives::task::consume_budget().await;
            applied.changed().await.assured(
                "the consensus observer retains its applied-revision sender for the server \
                 lifetime",
            );
        }
        let _operation = self.inner.ownership_handoff_operations.lock().await;
        self.verify_ownership_handoff_coordinator(&request.coordination)
            .await?;
        self.end_ownership_holds_of_former_coordinators(
            &request.coordination,
            request.authoritative_revision,
        )
        .await;
        let schedule = self.inner.consensus.current_schedule().await;
        let revision_plan = PlannedClusterRevision::between(None, &schedule)
            .map_err(|error| OwnershipHandoffError::schedule(format!("{error:#}")))?;
        let discarded = self
            .inner
            .runtime
            .reconcile_prepared_ownership_handoffs(&request.coordination, &revision_plan)?;
        let discarded = u64::try_from(discarded)
            .assured("a preparation map indexed in memory cannot exceed the u64 range");
        #[cfg(feature = "testing")]
        self.inner.runtime.record_ownership_handoff_reconciliation(
            self.inner.consensus.local_node_id(),
            discarded,
        );
        Ok(discarded)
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
                        let _operation = service.inner.ownership_handoff_operations.lock().await;
                        service
                            .verify_ownership_handoff_coordinator(&request.coordination)
                            .await?;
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

    pub(in crate::application) fn register_ownership_handoff_reconciliation_handler(
        &self,
        interconnect: &Transport,
    ) -> Result<(), Report<HandlerRegistrationError>> {
        let service = self.clone();
        interconnect.register_handler::<RemoteReconcileOwnershipHandoffPreparationsRequest, _, _>(
            move |_context, request| {
                let service = service.clone();
                async move {
                    match service
                        .reconcile_local_ownership_handoff_preparations(&request)
                        .await
                    {
                        Ok(discarded) => Ok(discarded),
                        Err(error) => Err(OwnershipHandoffError::remote_rejection(&error)),
                    }
                }
            },
        )
    }

    async fn reconcile_cluster_ownership_handoff_preparations(&self) -> OwnershipHandoffResult<()> {
        let authority = self
            .inner
            .interconnect
            .next_coordination_identity()
            .map_err(|error| OwnershipHandoffError::transport(error.to_string()))?;
        let authoritative_revision = self
            .inner
            .consensus
            .establish_ownership_handoff_reconciliation(authority.clone())
            .await
            .map_err(|error| OwnershipHandoffError::schedule(error.to_string()))?;
        let request = RemoteReconcileOwnershipHandoffPreparationsRequest {
            coordination: authority,
            authoritative_revision,
        };
        let mut nodes = self.available_node_ids().await;
        if !nodes
            .iter()
            .any(|node| node == self.inner.consensus.local_node_id())
        {
            nodes.push(self.inner.consensus.local_node_id().clone());
        }
        nodes.sort();
        nodes.dedup();

        let mut requests = FuturesUnordered::new();
        for node in nodes {
            let service = self.clone();
            let request = request.clone();
            requests.push(async move {
                let result = if node == *service.inner.consensus.local_node_id() {
                    service
                        .reconcile_local_ownership_handoff_preparations(&request)
                        .await
                } else {
                    // A reconciliation pass waits for every live node: one that is slow costs the
                    // pass latency, and liveness ends the wait for one that is gone.
                    let response = service.inner.interconnect.request(&node, request).await;
                    match response {
                        Ok(response) => response
                            .map_err(|error| OwnershipHandoffError::participant(error.to_string())),
                        Err(error) => Err(OwnershipHandoffError::transport(error.to_string())),
                    }
                };
                (node, result)
            });
        }
        let mut failure = None;
        while let Some((node, result)) = requests.next().await {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = result {
                debug!(
                    %node,
                    error = %format_args!("{error:#}"),
                    "ownership handoff preparation reconciliation remains pending"
                );
                if failure.is_none() {
                    failure = Some(OwnershipHandoffError::participant(format!(
                        "node '{node}' did not reconcile ownership handoff preparations: {error}"
                    )));
                }
            }
        }
        match failure {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    pub(in crate::application) async fn run_ownership_handoff_preparation_reconciliation(&self) {
        if self
            .inner
            .drain_support_shutdown
            .run_until_cancelled(sleep(self.inner.gossip_interval))
            .await
            .is_none()
        {
            return;
        }
        let mut observed = None;
        let mut followup_at = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.inner.drain_support_shutdown.is_cancelled() {
                return;
            }
            let input = self.inner.consensus.automatic_schedule_input().await;
            if let Ok(input) = input {
                let fence = input.fence();
                let tenure = fence.leader_tenure().clone();
                let incarnations = self.available_node_incarnations().await;
                let observation = (tenure, incarnations);
                let changed = observed.as_ref() != Some(&observation);
                let followup_due = followup_at
                    .is_some_and(|deadline| nervix_primitives::time::Instant::now() >= deadline);
                if changed || followup_due {
                    match self
                        .reconcile_cluster_ownership_handoff_preparations()
                        .await
                    {
                        Ok(()) => {
                            observed = Some(observation);
                            if changed {
                                let followup_delay =
                                    self.inner.runtime.entity_gate_deadline().checked_mul(2);
                                followup_at = match followup_delay {
                                    Some(delay) => {
                                        nervix_primitives::time::Instant::now().checked_add(delay)
                                    }
                                    None => None,
                                };
                            } else {
                                followup_at = None;
                            }
                        }
                        Err(error) => {
                            debug!(
                                error = %format_args!("{error:#}"),
                                "ownership handoff preparation reconciliation will retry"
                            );
                        }
                    }
                }
            } else {
                observed = None;
                followup_at = None;
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                _ = sleep(self.cluster_parameters().ownership_handoff_poll_interval()) => {}
            }
        }
    }

    /// Gives up a planned move whose schedule was not committed, as far as this node knows.
    ///
    /// A move whose write may still be recorded keeps its hold until that is settled, so its source
    /// never moves past the state the move copies while the write may be recorded.
    pub(in crate::application) async fn abort_planned_ownership_handoff(
        &self,
        mut handoff: PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
        commit: PlannedMoveCommit,
    ) {
        if handoff.preparations.publication_may_be_in_flight {
            handoff.preparations.schedule_remaining_cleanup();
        } else {
            self.discard_attempted_ownership_handoff_preparations(&mut handoff.preparations)
                .await;
        }
        if commit == PlannedMoveCommit::NotRecorded {
            handoff.gate.settle(HoldSettlement::Unproposed);
        }
        self.release_cluster_entity_gates_recording(handoff.gate, impact)
            .await;
    }

    pub(in crate::application) async fn activate_local_ownership_handoff_state(
        &self,
        request: &RemoteActivateOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let deadline = nervix_primitives::time::Instant::now()
            .checked_add(request.activation_budget)
            .ok_or_else(|| {
                OwnershipHandoffError::deadline(
                    "ownership handoff activation deadline exceeds the runtime instant range",
                )
            })?;
        let activation = async {
            if request.destination != *self.inner.consensus.local_node_id() {
                return Err(OwnershipHandoffError::participant(format!(
                    "ownership handoff for {} '{}' targets node '{}' but reached '{}'",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.destination,
                    self.inner.consensus.local_node_id()
                )));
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

            let mut schedule_rx = self.inner.consensus.subscribe_schedule();
            loop {
                nervix_primitives::task::consume_budget().await;
                let schedule = self.inner.consensus.current_schedule().await;
                let current = schedule.domain(&request.domain).ok_or_else(|| {
                    OwnershipHandoffError::schedule(format!(
                        "domain '{}' has no committed schedule while activating ownership handoff",
                        request.domain.as_str()
                    ))
                })?;
                let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
                let fingerprints = ownership_fingerprints(current)?;
                if fingerprints.target(&moved) == request.target_schedule_fingerprint {
                    let node = current.node(&request.entity).ok_or_else(|| {
                        OwnershipHandoffError::schedule(format!(
                            "{} '{}' is absent from the ownership handoff target schedule",
                            request.entity.kind.as_str(),
                            request.entity.identifier.as_str()
                        ))
                    })?;
                    if !node
                        .placement
                        .unit(request.unit)
                        .is_some_and(|unit| unit.is_primary_on(&request.destination))
                    {
                        return Err(OwnershipHandoffError::participant(format!(
                            "{} '{}' is not owned by destination node '{}' in the committed \
                             target schedule",
                            request.entity.kind.as_str(),
                            request.entity.identifier.as_str(),
                            request.destination
                        )));
                    }
                    break;
                }
                if fingerprints.base(&moved) != request.base_schedule_fingerprint {
                    return Err(OwnershipHandoffError::schedule(format!(
                        "domain '{}' advanced to another ownership of {} '{}'{} before ownership \
                         handoff activation",
                        request.domain.as_str(),
                        request.entity.kind.as_str(),
                        request.entity.identifier.as_str(),
                        request.unit.label_suffix(),
                    )));
                }
                schedule_rx.changed().await.assured(
                    "the consensus observer retains its schedule sender for the server lifetime",
                );
            }

            self.inner
                .runtime
                .wait_for_ownership_handoff_activation(request)
                .await
        };

        nervix_primitives::time::timeout_at(deadline, activation)
            .await
            .map_err(|_| {
                OwnershipHandoffError::deadline(format!(
                    "timed out waiting for {} '{}' to activate on node '{}'",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.destination
                ))
            })?
    }

    async fn activate_planned_ownership_handoff(
        &self,
        domain: &DomainName,
        handoff: &PlannedOwnershipHandoff,
    ) -> OwnershipHandoffResult<()> {
        self.verify_planned_ownership_handoff_incarnations(handoff)
            .await?;
        for moved in &handoff.moves {
            nervix_primitives::task::consume_budget().await;
            let source_incarnation = *handoff
                .node_incarnations
                .get(&moved.former_owner)
                .verified("every planned former owner has a bound incarnation");
            let destination_incarnation = *handoff
                .node_incarnations
                .get(&moved.destination)
                .verified("every planned destination has a bound incarnation");
            let remaining = handoff
                .activation_deadline
                .saturating_duration_since(nervix_primitives::time::Instant::now());
            if remaining.is_zero() {
                return Err(OwnershipHandoffError::deadline(format!(
                    "timed out waiting for {} '{}' to activate on node '{}'",
                    moved.entity.kind.as_str(),
                    moved.entity.identifier.as_str(),
                    moved.destination
                )));
            }
            let fingerprints = handoff.fingerprints.of_unit(&moved.entity, moved.unit);
            let request = RemoteActivateOwnershipHandoffStateRequest {
                coordination: handoff.gate.coordination.clone(),
                operation_id: handoff.operation_id.clone(),
                source: moved.former_owner.clone(),
                destination: moved.destination.clone(),
                source_incarnation,
                destination_incarnation,
                domain: domain.clone(),
                unit: moved.unit,
                entity: moved.entity.clone(),
                base_schedule_fingerprint: fingerprints.base,
                target_schedule_fingerprint: fingerprints.target,
                activation_budget: remaining,
            };
            if request.destination == *self.inner.consensus.local_node_id() {
                self.activate_local_ownership_handoff_state(&request)
                    .await?;
            } else {
                let destination = request.destination.clone();
                let response = self
                    .inner
                    .interconnect
                    .request_by(
                        &destination,
                        request,
                        nervix_interconnect::ExchangeDeadline::OperationCeiling(
                            handoff.activation_deadline,
                        ),
                    )
                    .await
                    .change_context(OwnershipHandoffError::Transport(
                        "ownership handoff activation".to_owned(),
                    ))?;
                response.map_err(OwnershipHandoffError::of_remote_rejection)?;
            }
        }
        Ok(())
    }

    /// Waits until every live participant of `handoff`'s hold has prepared the committed runtime
    /// revision, or a later one, within the handoff's activation deadline.
    ///
    /// The participants admit work into the moved unit, hold work it drains, or run it once it
    /// activates, so each of them must route by the committed revision before its fence opens. A
    /// node that runs none of the unit is not waited for: it completes the revision through its
    /// own installation.
    pub(in crate::application) async fn wait_for_ownership_handoff_participants(
        &self,
        handoff: &PlannedOwnershipHandoff,
    ) -> Result<(), Report<crate::runtime::RuntimeError>> {
        let revision = self.inner.consensus.current_runtime_revision().await;
        wait_for_application_revision(
            self.barrier_node(),
            revision,
            ApplicationRevisionPhase::RuntimePrepared,
            ApplicationRevisionParticipants::LiveAmong(&handoff.participants),
            handoff.activation_deadline,
        )
        .await
        .map_err(|incomplete| incomplete.preparation_error(revision))
    }

    pub(in crate::application) async fn finish_planned_ownership_handoff(
        &self,
        domain: &DomainName,
        mut handoff: PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> OwnershipHandoffResult<()> {
        handoff.mark_committed(self.inner.consensus.current_runtime_revision().await);
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_activation_if_armed(domain)
            .await;
        let activation = self
            .activate_planned_ownership_handoff(domain, &handoff)
            .await;
        if let Err(error) = activation {
            let hold_duration = handoff.started_at.elapsed();
            let reason = format!("{error:#}");
            for moved in &handoff.moves {
                warn!(
                    domain = domain.as_str(),
                    kind = moved.entity.kind.as_ref(),
                    name = moved.entity.identifier.as_str(),
                    former_owner = %moved.former_owner,
                    destination = %moved.destination,
                    hold_duration_millis = hold_duration.as_millis(),
                    promoted_replica = moved.promoted_replica,
                    error = reason.as_str(),
                    "planned ownership handoff destination did not confirm activation"
                );
            }
            if let (Some(impact), Some(attempt)) = (impact, handoff.gate.impact_attempt()) {
                impact.fail(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Ownership,
                    reason,
                );
                impact.uncertain(
                    attempt,
                    nervix_models::ImpactDiagnosticKind::Recovery,
                    "ownership gate remains held until every participant applies the move",
                );
            }
            self.keep_planned_ownership_handoff_until_applied(domain, handoff);
            return Err(error);
        }
        let hold_duration = handoff.started_at.elapsed();
        for attempt in handoff.preparations.attempts.values() {
            let moved = &attempt.moved;
            info!(
                domain = domain.as_str(),
                kind = moved.entity.kind.as_ref(),
                name = moved.entity.identifier.as_str(),
                unit = ?moved.unit,
                former_owner = %moved.former_owner,
                destination = %moved.destination,
                coordination = %handoff.preparations.coordination,
                hold_duration_millis = hold_duration.as_millis(),
                promoted_replica = moved.promoted_replica,
                input_checkpoint_count = attempt.input_checkpoint_count,
                state_transferred = attempt.input_checkpoint_count != 0,
                "planned ownership handoff completed"
            );
        }
        self.discard_attempted_ownership_handoff_preparations(&mut handoff.preparations)
            .await;
        self.release_cluster_entity_gates_and_wait_recording(handoff.gate, impact)
            .await
            .map_err(|error| OwnershipHandoffError::transport(format!("{error:#}")))?;
        Ok(())
    }

    /// Keeps a committed handoff's hold after this node could not apply its revision, or saw a
    /// participant fail to, until every participant applies it; see
    /// [`Self::keep_planned_ownership_handoff_until_applied`].
    pub(in crate::application) fn hold_planned_ownership_handoff_until_applied(
        &self,
        domain: &DomainName,
        handoff: PlannedOwnershipHandoff,
        error: &Report<crate::runtime::RuntimeError>,
        impact: Option<&TransactionStepImpactRecorder>,
    ) {
        let hold_duration = handoff.started_at.elapsed();
        let error = format!("{error:#}");
        for moved in &handoff.moves {
            warn!(
                domain = domain.as_str(),
                kind = moved.entity.kind.as_ref(),
                name = moved.entity.identifier.as_str(),
                former_owner = %moved.former_owner,
                destination = %moved.destination,
                hold_duration_millis = hold_duration.as_millis(),
                promoted_replica = moved.promoted_replica,
                error = error.as_str(),
                "planned ownership handoff activation failed; gate remains held until every \
                 participant applies it"
            );
        }
        if let (Some(impact), Some(attempt)) = (impact, handoff.gate.impact_attempt()) {
            impact.fail(
                attempt,
                nervix_models::ImpactDiagnosticKind::Activation,
                error,
            );
            impact.uncertain(
                attempt,
                nervix_models::ImpactDiagnosticKind::Recovery,
                "ownership gate remains held until every participant applies the move",
            );
        }
        self.keep_planned_ownership_handoff_until_applied(domain, handoff);
    }

    /// Keeps a committed handoff's hold until every live participant has prepared the committed
    /// runtime revision, then activates the moved units on their destinations and releases the
    /// hold, in the background. A participant that keeps failing to apply the revision keeps the
    /// moved units paused, never routed to a node that does not run them, for as long as this node
    /// leads. Once the leadership that coordinates the hold ends, or a participant that restarted
    /// makes activation impossible, each participant is left to end its hold as soon as it runs the
    /// committed revision itself.
    fn keep_planned_ownership_handoff_until_applied(
        &self,
        domain: &DomainName,
        handoff: PlannedOwnershipHandoff,
    ) {
        let service = self.clone();
        let domain = domain.clone();
        drop(nervix_primitives::task::spawn(async move {
            Box::pin(service.complete_held_ownership_handoff(domain, handoff)).await;
        }));
    }

    async fn complete_held_ownership_handoff(
        &self,
        domain: DomainName,
        mut handoff: PlannedOwnershipHandoff,
    ) {
        handoff.mark_committed(self.inner.consensus.current_runtime_revision().await);
        // How long one round waits for the participants before it looks at the leadership, the
        // participants' runs and the activation again.
        let round = self.inner.runtime.entity_gate_deadline();
        let mut observer = self.inner.application_progress.observer();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self
                .inner
                .consensus
                .observed_end_of(&handoff.tenure)
                .is_some()
            {
                // Dropping the handoff sends its releases in the background, and the next leader's
                // reconciliation ends the hold of every participant they do not reach.
                debug!(
                    domain = domain.as_str(),
                    term = handoff.tenure.term(),
                    "the leadership that coordinates a committed ownership handoff ended before \
                     every participant applied it"
                );
                return;
            }
            if let Err(error) = self
                .verify_planned_ownership_handoff_incarnations(&handoff)
                .await
            {
                warn!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "a committed ownership handoff can no longer activate; releasing its hold"
                );
                if let Err(error) = self
                    .release_cluster_entity_gates_and_wait_recording(handoff.gate, None)
                    .await
                {
                    warn!(
                        domain = domain.as_str(),
                        error = %format_args!("{error:#}"),
                        "failed to release a committed ownership handoff's hold"
                    );
                }
                return;
            }
            let Some(round_end) = nervix_primitives::time::Instant::now().checked_add(round) else {
                return;
            };
            handoff.activation_deadline = round_end;
            // Observed before the barrier reads progress, so a participant that applies the
            // revision after this read wakes the wait below.
            drop(observer.observe());
            if self
                .wait_for_ownership_handoff_participants(&handoff)
                .await
                .is_ok()
            {
                match self
                    .activate_planned_ownership_handoff(&domain, &handoff)
                    .await
                {
                    Ok(()) => {
                        for moved in &handoff.moves {
                            info!(
                                domain = domain.as_str(),
                                kind = moved.entity.kind.as_ref(),
                                name = moved.entity.identifier.as_str(),
                                former_owner = %moved.former_owner,
                                destination = %moved.destination,
                                hold_duration_millis = handoff.started_at.elapsed().as_millis(),
                                "planned ownership handoff completed once every participant \
                                 applied it"
                            );
                        }
                        self.discard_attempted_ownership_handoff_preparations(
                            &mut handoff.preparations,
                        )
                        .await;
                        if let Err(error) = self
                            .release_cluster_entity_gates_and_wait_recording(handoff.gate, None)
                            .await
                        {
                            warn!(
                                domain = domain.as_str(),
                                error = %format_args!("{error:#}"),
                                "failed to release a completed ownership handoff's hold"
                            );
                        }
                        return;
                    }
                    Err(error) => {
                        debug!(
                            domain = domain.as_str(),
                            error = %format_args!("{error:#}"),
                            "retrying the activation of a committed ownership handoff"
                        );
                    }
                }
            }
            nervix_primitives::select! {
                biased;
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                _ = nervix_primitives::time::sleep_until(round_end) => {}
                () = observer.changed() => {}
            }
        }
    }
}

mod preparation;

#[cfg(test)]
#[path = "ownership_handoff_tests.rs"]
mod tests;
