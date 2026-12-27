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
    EntityGateTargets, NodePlacement, NodeRef, NodeUnitRef, OwnershipStateRecoveryOutcome,
    OwnershipStateResetCause, OwnershipTransition, PlacedNode, RelayName, ScheduledDomain,
    ScheduledNode, Unit,
};
use nervix_primitives::{
    sync::StdArc,
    time::{sleep, uuid_v7},
};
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

/// Which predecessor fingerprint a handoff preparation validates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseFingerprintScope {
    PlannedHandoff,
    ForcedRecovery,
}

impl HandoffFingerprints {
    fn of(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
    ) -> OwnershipHandoffResult<Self> {
        Self::collect(
            current,
            planned,
            moves,
            BaseFingerprintScope::PlannedHandoff,
        )
    }

    fn for_forced_recovery(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
    ) -> OwnershipHandoffResult<Self> {
        Self::collect(
            current,
            planned,
            moves,
            BaseFingerprintScope::ForcedRecovery,
        )
    }

    fn collect(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
        scope: BaseFingerprintScope,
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
                let base = match scope {
                    BaseFingerprintScope::PlannedHandoff => current.base(&unit),
                    BaseFingerprintScope::ForcedRecovery => current.forced_recovery_base(&unit),
                };
                let fingerprints = UnitHandoffFingerprints {
                    base,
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
    source_attempts: Vec<(ClusterNodeName, RemotePrepareForcedOwnershipRecoveryRequest)>,
    publication_may_be_applied: bool,
    publication_confirmed: bool,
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
            source_attempts: Vec::new(),
            publication_may_be_applied: false,
            publication_confirmed: false,
        }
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
        let mut attempts = std::mem::take(&mut self.attempts)
            .into_iter()
            .map(|request| (request.destination.clone(), request))
            .chain(std::mem::take(&mut self.source_attempts))
            .collect::<Vec<_>>();
        let publication_uncertain = self.publication_may_be_applied;
        self.service.inner.service_tasks.spawn(async move {
            let retry_interval = service
                .inner
                .operational
                .control_plane
                .entity_gate_release_retry_interval();
            if publication_uncertain {
                // A failed publication can have committed before its answer was lost. An
                // authoritative barrier settles it before any participant discards its copies.
                let settled = service
                    .inner
                    .drain_support_shutdown
                    .run_until_cancelled(async {
                        loop {
                            nervix_primitives::task::consume_budget().await;
                            if service.inner.consensus.current_leader().await.as_ref()
                                != Some(service.inner.consensus.local_node_id())
                            {
                                return false;
                            }
                            if let Ok(authority) =
                                service.inner.interconnect.next_coordination_identity()
                                && service
                                    .inner
                                    .consensus
                                    .establish_ownership_handoff_reconciliation(authority)
                                    .await
                                    .is_ok()
                            {
                                return true;
                            }
                            nervix_primitives::declare_timer!(
                                retry,
                                "Retry an uncertain forced-recovery proposal barrier while this node leads",
                                setting = "control-plane-entity-gate-release-retry-interval" => sleep(retry_interval)
                            )
                            .await;
                        }
                    })
                    .await;
                if settled != Some(true) {
                    // The next leader's reconciliation discards this leader's unpublished holds.
                    return;
                }
                let schedule = service.inner.consensus.current_schedule().await;
                let plan = match PlannedClusterRevision::of(&schedule) {
                    Ok(plan) => plan,
                    Err(error) => {
                        warn!(error = %format_args!("{error:#}"),
                            "could not classify an uncertain forced-recovery publication");
                        return;
                    }
                };
                attempts.retain(|(_, request)| {
                    !plan.domains.get(&request.domain).is_some_and(|change| {
                        Runtime::forced_recovery_is_committed(request, &change.revision)
                    })
                });
            }
            let mut pending = FuturesUnordered::new();
            for (participant, preparation) in attempts {
                let service = &service;
                pending.push(async move {
                    loop {
                        nervix_primitives::task::consume_budget().await;
                        match service
                            .discard_forced_recovery_on_node(&participant, &preparation)
                            .await
                        {
                            Ok(()) => return,
                            Err(error) => debug!(
                                domain = preparation.domain.as_str(),
                                participant = %participant,
                                operation_id = preparation.operation_id,
                                error = %format_args!("{error:#}"),
                                "forced recovery preparation discard remains pending"
                            ),
                        }
                        nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resends the discard of a forced-recovery preparation, with no end but node stop. https://app.clickup.com/t/86bd9gtwp", sleep(retry_interval)).await;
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
    let transition_id = uuid_v7().to_string();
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
                    let stays_on_same_node = planned_node
                        .and_then(|node| node.placement.unit(*unit))
                        .and_then(|placement| placement.primary_node.as_ref())
                        == Some(old_owner);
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

impl SessionServiceImpl {
    async fn discard_forced_recovery_on_node(
        &self,
        participant: &ClusterNodeName,
        preparation: &RemotePrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<()> {
        if participant == self.inner.consensus.local_node_id() {
            return self
                .discard_local_forced_ownership_recovery(preparation.clone())
                .await;
        }
        self.inner
            .interconnect
            .request(
                participant,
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

    /// Drains the whole hold of a planned move of `targets` that holds `relays`, and then ends the
    /// hold's phases: the drain of the whole hold froze everything the phases had frozen.
    async fn drain_planned_move_hold(
        &self,
        gate: &mut ClusterEntityGate,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        former_owners: &[ClusterNodeName],
        preparation_deadline: nervix_primitives::time::Instant,
        recorder: Option<&TransactionStepImpactRecorder>,
    ) -> Result<(), Report<DomainAlterError>> {
        self.wait_for_cluster_entity_drain(
            gate,
            relays,
            targets,
            purpose,
            former_owners,
            preparation_deadline,
        )
        .await?;
        self.end_hold_phases(gate, recorder).await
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

    /// Resolves once this node no longer leads under `tenure`, as far as it observes: another
    /// leadership followed it, or this node stopped observing the leadership.
    pub(in crate::application) async fn leadership_ended(&self, tenure: &LeaderTenure) {
        let mut topology = self.inner.consensus.subscribe_topology();
        topology.changed_tenure(Some(tenure)).await;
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
        // A moved node that delivers into a relay the hold fences drains and freezes before that
        // relay closes.
        let hold_order = gate_plan.hold_order(Some(current));
        // The hold waits until the records of every moved ingestor are finished, and a node that takes
        // no other part in the move can hold them.
        let carriers = gate_plan.record_carriers(Some(current));
        // A node that hands batches to the owner of a relay the hold fences engages before that
        // owner, so that the batches it still sends enter the relay.
        let engagement_order = gate_plan.engagement_order(Some(current));
        // An ALTER that changes an ingestor's INSTANCES freezes unit state without overriding
        // surviving instances' ON QUIESCE mode; departing instances are already suspended by the
        // departing-units drain before surviving instances pause. Real node-to-node moves keep
        // EntityGatePurpose::OwnershipHandoff and ignore ON QUIESCE.
        let handoff_purpose = if moves
            .iter()
            .any(|moved| matches!(moved.input, PlannedOwnershipInput::IngestorUnits(_)))
        {
            EntityGatePurpose::IngestorLayoutChange
        } else {
            EntityGatePurpose::OwnershipHandoff
        };
        let engagement = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(
                preparation_deadline,
                self.engage_cluster_entity_gates_in_order(
                    ClusterEntityGateScope {
                        domain,
                        relays,
                        targets,
                        purpose: handoff_purpose,
                        participants: EntityGateParticipants::AvailableAmong(&participants),
                        carriers: &carriers,
                        engagement_order: &engagement_order,
                    },
                    &hold_order,
                    preparation_deadline,
                    impact.clone(),
                ),
            )
        );
        // A participant answers only the node it sees leading, and waits for that. A coordinator
        // whose leadership ended takes its requests back itself, so no participant waits for it.
        let mut gate = nervix_primitives::select! {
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
        }
        .map_err(|_| {
            Report::new(DomainAlterError::EntityGate {
                domain: domain.clone(),
                operation: handoff_purpose.operation_name(),
                reason: "timed out preparing the ownership-handoff gate".to_string(),
            })
        })??;
        let coordination = gate.coordination.clone();
        #[cfg(feature = "testing")]
        self.inner.runtime.pause_entity_gate_if_armed(domain).await;
        let recorder = impact.as_ref().map(|(impact, _)| *impact);
        if let Err(error) = self
            .drain_planned_move_hold(
                &mut gate,
                relays,
                targets,
                handoff_purpose,
                &former_owners,
                preparation_deadline,
                recorder,
            )
            .await
        {
            self.release_failed_ownership_gate(gate, recorder, &error)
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
            self.wait_for_holds_of_former_coordinators(&request).await?;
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

    /// Waits, once the coordinator of `request` is the node that leads, until no hold that another
    /// coordinator process keeps over the unit it prepares is left on this node.
    ///
    /// A leader prepares a move again after its predecessor's move left this node holding the same
    /// unit, and this node refuses a second preparation while that hold lasts. The leader's
    /// reconciliation ends the hold once this node has applied its barrier, so the preparation
    /// waits for that, before it takes the lock the reconciliation needs. The coordinator's
    /// preparation deadline ends the wait with its request.
    async fn wait_for_holds_of_former_coordinators(
        &self,
        request: &RemotePrepareOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        self.verify_ownership_handoff_coordinator(&request.coordination)
            .await?;
        self.inner
            .runtime
            .wait_for_other_ownership_holds_to_end(
                &request.coordination,
                &request.domain,
                &NodeUnitRef::new(request.entity.clone(), request.unit),
            )
            .await;
        Ok(())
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
                        nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resends a handoff confirmation after a transport failure, within the preparation deadline. https://app.clickup.com/t/86bd9gtwp", sleep(
                            self.inner
                                .operational
                                .control_plane
                                .entity_gate_release_retry_interval(),
                        ))
                        .await;
                    }
                }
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
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Resends the discard of handoff preparations, with no end but node stop. https://app.clickup.com/t/86bd9gtwp", sleep(self.inner.operational.control_plane.entity_gate_release_retry_interval())) => {}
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
        let revision_plan = PlannedClusterRevision::of(&schedule)
            .map_err(|error| OwnershipHandoffError::schedule(format!("{error:#}")))?;
        let Some(tenure) = self.inner.consensus.current_leader_tenure() else {
            return Err(OwnershipHandoffError::participant(
                "the reconciliation coordinator no longer holds the observed leadership",
            ));
        };
        if tenure.leader_id() != request.coordination.coordinator() {
            return Err(OwnershipHandoffError::participant(
                "the reconciliation coordinator no longer holds the observed leadership",
            ));
        }
        let leader_term = tenure.term();
        let discarded = self
            .inner
            .runtime
            .reconcile_prepared_ownership_handoffs(&request.coordination, &revision_plan)?;
        let forced_discarded = self
            .inner
            .runtime
            .reconcile_forced_recovery_acknowledgement_holds(
                &request.coordination,
                leader_term,
                &revision_plan,
            )
            .await?;
        let discarded = discarded
            .checked_add(forced_discarded)
            .assured("the number of locally held preparations fits usize");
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
                        service
                            .wait_for_holds_of_former_coordinators(&request)
                            .await?;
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
            .run_until_cancelled(nervix_primitives::expect_lint!(nervix::undeclared_timer, "One-off start delay before the first reconciliation pass. https://app.clickup.com/t/86bd9gubh", sleep(self.inner.gossip_interval)))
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
                                let followup_delay = nervix_primitives::expect_lint!(
                                    nervix::hidden_tunable,
                                    "the follow-up stays two entity gate deadlines until its repair task gives it to \
                                     AUTOMATIC_CHANGE_TIMEOUT's owner https://app.clickup.com/t/86bd1knym",
                                    self.inner.runtime.entity_gate_deadline().checked_mul(2)
                                );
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
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Rechecks leader tenure and member runs before reconciling ownership. https://app.clickup.com/t/86bd9gubh", sleep(self.cluster_parameters().ownership_handoff_poll_interval())) => {}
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
}

mod activation;
mod preparation;

#[cfg(test)]
#[path = "ownership_handoff_tests.rs"]
mod tests;
