//! Runtime-state ownership handoff identities and activation state.
//!
//! Layer: data plane.
//!
//! - **Owns.** Exact prepared and activated transitions of recorded moves, and the discard of what
//!   a move left once its record no longer holds it.
//! - **Depends on.** Recorded moves, schedules and persisted runtime state.
//! - **Must not know.** Handoff transport, schedule planning or state-store key encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "state handoff checkpoints and authority changes transfer one ownership \
                  generation"
    )
)]

use super::*;

#[derive(Debug, Clone)]
pub(in crate::runtime) struct PreparedRuntimeStateHandoff {
    /// The recorded move the copy was prepared for.
    pub(in crate::runtime) move_id: MoveId,
    pub(in crate::runtime) source: ClusterNodeName,
    pub(in crate::runtime) destination: ClusterNodeName,
    pub(in crate::runtime) source_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) destination_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) unit: nervix_models::Unit,
    pub(in crate::runtime) activation: watch::Sender<OwnershipHandoffActivation>,
    /// The copies this node's store holds for the move, never their payloads.
    pub(in crate::runtime) checkpoints: Vec<(RuntimeStatePlacement, HeldCopy)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum OwnershipHandoffActivation {
    Prepared,
    Activated,
}

/// Why a destination does not answer that it activated the copy of a recorded move.
#[derive(Debug)]
pub(crate) enum OwnershipHandoffActivationFailure {
    /// The destination holds no copy of the moved unit, so it does not run the unit.
    CopyMissing,
    Failed(Report<OwnershipHandoffError>),
}

/// The transition of one unit a recorded move makes: the move, the runs it moves the unit between,
/// and the unit.
#[derive(Debug, Clone, Copy)]
pub(super) struct OwnershipHandoffTransitionRef<'a> {
    pub(super) move_id: MoveId,
    pub(super) source: &'a ClusterNodeName,
    pub(super) destination: &'a ClusterNodeName,
    pub(super) source_incarnation: ClusterNodeIncarnation,
    pub(super) destination_incarnation: ClusterNodeIncarnation,
    pub(super) domain: &'a DomainName,
    pub(super) entity: &'a NodeRef,
    pub(super) unit: nervix_models::Unit,
}

impl<'a> From<&'a nervix_interconnect::ActivateOwnershipHandoffStateRequest>
    for OwnershipHandoffTransitionRef<'a>
{
    fn from(request: &'a nervix_interconnect::ActivateOwnershipHandoffStateRequest) -> Self {
        Self {
            move_id: request.step.id,
            source: &request.source,
            destination: &request.destination,
            source_incarnation: request.source_incarnation,
            destination_incarnation: request.destination_incarnation,
            domain: &request.domain,
            entity: &request.entity,
            unit: request.unit,
        }
    }
}

impl<'a> From<&'a nervix_interconnect::ConfirmOwnershipHandoffStateRequest>
    for OwnershipHandoffTransitionRef<'a>
{
    fn from(request: &'a nervix_interconnect::ConfirmOwnershipHandoffStateRequest) -> Self {
        Self {
            move_id: request.step.id,
            source: &request.source,
            destination: &request.destination,
            source_incarnation: request.source_incarnation,
            destination_incarnation: request.destination_incarnation,
            domain: &request.domain,
            entity: &request.entity,
            unit: request.unit,
        }
    }
}

impl PreparedRuntimeStateHandoff {
    pub(super) fn matches(&self, transition: OwnershipHandoffTransitionRef<'_>) -> bool {
        self.move_id == transition.move_id
            && self.source == *transition.source
            && self.destination == *transition.destination
            && self.source_incarnation == transition.source_incarnation
            && self.destination_incarnation == transition.destination_incarnation
            && self.unit == transition.unit
    }

    /// Whether `node`, as a committed schedule places it, runs this preparation's unit on its
    /// destination under the transition its move's switch wrote, which carries the moved state
    /// complete.
    pub(super) fn belongs_to_committed_transition(&self, node: &ExecutionNode) -> bool {
        let Some(placed) = node.units.get(&self.unit) else {
            return false;
        };
        if placed.primary_node.as_ref() != Some(&self.destination) {
            return false;
        }
        let Some(transition) = placed.ownership_transition.as_ref() else {
            return false;
        };
        self.move_id.names(transition)
            && transition.source == self.source
            && transition.destination == self.destination
            && transition.state_recovery == OwnershipStateRecoveryOutcome::Complete
            && transition.resets.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ActivatedRuntimeStateHandoff {
    pub(in crate::runtime) move_id: MoveId,
    pub(in crate::runtime) source: ClusterNodeName,
    pub(in crate::runtime) destination: ClusterNodeName,
    pub(in crate::runtime) source_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) destination_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) unit: nervix_models::Unit,
}

impl ActivatedRuntimeStateHandoff {
    pub(super) fn matches(&self, transition: OwnershipHandoffTransitionRef<'_>) -> bool {
        self.move_id == transition.move_id
            && self.source == *transition.source
            && self.destination == *transition.destination
            && self.source_incarnation == transition.source_incarnation
            && self.destination_incarnation == transition.destination_incarnation
            && self.unit == transition.unit
    }
}

impl Runtime {
    /// The recorded move that switched `unit` of `node` to this node and carries its state complete,
    /// while one does: the schedule places the unit here under the transition the move's switch
    /// wrote, and the moves this node applied with it still record that move.
    pub(super) fn recorded_move_switched_to(
        &self,
        revision: &ExecutionRevision,
        node: &ExecutionNode,
        unit: nervix_models::Unit,
        local_node_id: &ClusterNodeName,
    ) -> Option<MoveId> {
        let placed = node.units.get(&unit)?;
        if placed.primary_node.as_ref() != Some(local_node_id) {
            return None;
        }
        let transition = placed.ownership_transition.as_ref()?;
        if transition.state_recovery != OwnershipStateRecoveryOutcome::Complete
            || !transition.resets.is_empty()
        {
            return None;
        }
        // Only the switch of the move a transition's identity names writes that transition.
        let id = MoveId::of_transition(&transition.id)?;
        let recorded = self.inner.recorded_moves.load();
        let record = recorded.get(id)?;
        let moved = NodeUnitRef::new(node.identity(), unit);
        let switched = record.domain == revision.domain
            && record.phase == MovePhase::Switched
            && record.units.contains_key(&moved);
        switched.then_some(id)
    }

    /// Refuses to run `key`, which move `move_id` switched to this node, unless this node already
    /// activated the move's copy of it. A unit never starts without the state its move carries:
    /// the executor of the move records an explicit reset of what it cannot deliver.
    pub(super) fn require_activated_handoff(
        &self,
        key: &DomainNodeUnitRef,
        move_id: MoveId,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let activated_in_memory = self
            .inner
            .activated_runtime_state_handoffs
            .get(key)
            .is_some_and(|activated| activated.move_id == move_id);
        if activated_in_memory {
            return Ok(());
        }
        if let Some(store) = self.inner.state_store.as_ref()
            && store
                .handoff_activation(
                    move_id,
                    &key.entity.domain,
                    key.entity.kind(),
                    key.entity.identifier(),
                    key.unit,
                )?
                .is_some()
        {
            return Ok(());
        }
        Err(Report::new(
            RuntimePersistenceError::MissingOwnershipHandoffCopy,
        ))
    }

    /// Discards every copy this node prepared for a move that `recorded` no longer holds, and
    /// forgets the activations of such moves. A move's record is the only thing that keeps them:
    /// a participant's restart, the end of a hold or a leader change do not end them, and the end
    /// of the move, or of the unit it moved, does. A copy whose move switched to this node is
    /// activated by the same application before this runs, so an ended move never discards it.
    pub(crate) fn discard_unrecorded_handoff_preparations(
        &self,
        recorded: &RecordedMoves,
    ) -> OwnershipHandoffResult<usize> {
        let mut preparations = self
            .inner
            .prepared_runtime_state_handoffs
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().move_id))
            .collect::<Vec<_>>();
        preparations.sort_by(|(left, _), (right, _)| left.cmp(right));
        let mut discarded = 0_usize;
        for (entity, move_id) in preparations {
            if recorded.contains(move_id) {
                continue;
            }
            self.discard_prepared_ownership_handoff_state(
                move_id,
                &entity.entity.domain,
                &entity.entity.node,
                entity.unit,
            )
            .change_context(OwnershipHandoffError::Persistence)?;
            discarded = discarded
                .checked_add(1)
                .assured("the discarded count cannot exceed the collected preparation count");
            debug!(
                domain = entity.entity.domain.as_str(),
                kind = entity.entity.kind().as_str(),
                name = entity.entity.identifier().as_str(),
                %move_id,
                "discarded the prepared copy of a move that is no longer recorded"
            );
        }
        let mut activations = self
            .inner
            .activated_runtime_state_handoffs
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().move_id))
            .collect::<Vec<_>>();
        activations.sort_by(|(left, _), (right, _)| left.cmp(right));
        for (entity, move_id) in activations {
            if recorded.contains(move_id) {
                continue;
            }
            self.inner
                .activated_runtime_state_handoffs
                .remove_if(&entity, |_, activated| activated.move_id == move_id);
            if let Some(store) = self.inner.state_store.as_ref() {
                store
                    .forget_handoff_activation(
                        move_id,
                        &entity.entity.domain,
                        entity.entity.kind(),
                        entity.entity.identifier(),
                        entity.unit,
                    )
                    .change_context(OwnershipHandoffError::Persistence)?;
            }
        }
        Ok(discarded)
    }
}
