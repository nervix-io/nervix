//! Activating a switched recorded move, ending its hold and ending the move.
//!
//! Layer: control plane.
//!
//! - **Owns.** What follows the switch of a planned handoff: the activation of every moved unit
//!   on its destination, a destination's activation of the copy it prepared or its answer that it
//!   holds none, the explicit reset of every unit no copy reached, the release of the handoff's
//!   hold with the revision its move switched at, and the end of the move.
//! - **Depends on.** The interconnect to ask each destination to activate, the application
//!   progress every participant reports, the executor that ends and resets moves, and the planned
//!   handoff and its gate in the parent module.
//! - **Must not know.** Which schedule change asked for the move, or how the parent plans,
//!   captures, prepares or switches it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use super::*;

impl SessionServiceImpl {
    /// Answers whether this node, the destination of a unit move `request` switched, activated
    /// the copy it prepared, waiting until it applied the switch, within the request's budget. A
    /// destination that holds no copy does not run the unit, and answers that the copy is missing.
    pub(in crate::application) async fn activate_local_ownership_handoff_state(
        &self,
        request: &RemoteActivateOwnershipHandoffStateRequest,
    ) -> nervix_interconnect::OwnershipHandoffResponse<()> {
        let Some(deadline) =
            nervix_primitives::time::Instant::now().checked_add(request.activation_budget)
        else {
            return Err(OwnershipHandoffError::remote_rejection(
                &OwnershipHandoffError::deadline(
                    "ownership handoff activation deadline exceeds the runtime instant range",
                ),
            ));
        };
        let activation = async {
            if request.destination != *self.inner.consensus.local_node_id() {
                return Err(OwnershipHandoffError::remote_rejection(
                    &OwnershipHandoffError::participant(format!(
                        "ownership handoff for {} '{}' targets node '{}' but reached '{}'",
                        request.entity.kind.as_str(),
                        request.entity.identifier.as_str(),
                        request.destination,
                        self.inner.consensus.local_node_id()
                    )),
                ));
            }
            self.wait_for_switch_to_this_node(request)
                .await
                .map_err(|error| OwnershipHandoffError::remote_rejection(&error))?;
            // Wait until this run holds a valid scheduler admission decision before activating
            // any moved unit copy. Checking the recorded move first lets a stale or unrecorded
            // activation request be rejected immediately without waiting for admission.
            let mut admitted = self.inner.runtime_admission.subscribe_admitted();
            loop {
                nervix_primitives::task::consume_budget().await;
                drop(admitted.borrow_and_update());
                if self
                    .inner
                    .runtime_admission
                    .verify_still_admitted(&self.inner.consensus)
                {
                    break;
                }
                if admitted.changed().await.is_err() {
                    return Err(OwnershipHandoffError::remote_rejection(
                        &OwnershipHandoffError::participant(
                            "destination node stopped before receiving run admission".to_owned(),
                        ),
                    ));
                }
            }
            match self
                .inner
                .runtime
                .wait_for_ownership_handoff_activation(request)
                .await
            {
                Ok(()) => Ok(()),
                Err(OwnershipHandoffActivationFailure::CopyMissing) => {
                    Err(OwnershipHandoffFailure::CopyMissing {
                        node: self.inner.consensus.local_node_id().clone(),
                    })
                }
                Err(OwnershipHandoffActivationFailure::Failed(error)) => {
                    Err(OwnershipHandoffError::remote_rejection(&error))
                }
            }
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, activation)
        )
        .await
        {
            Ok(answer) => answer,
            Err(_) => Err(OwnershipHandoffError::remote_rejection(
                &OwnershipHandoffError::deadline(format!(
                    "timed out waiting for {} '{}' to activate on node '{}'",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.destination
                )),
            )),
        }
    }

    /// Waits until this node's applied record holds the move of `request` switched, with the moved
    /// unit placed on this node under the move's transition. Refuses a move that is no longer
    /// recorded and a step from a leadership this node knows to be over.
    ///
    /// Which run of this node prepared the copy decides nothing once the move switched: a request
    /// activates nothing, and only asks whether this node's application of the switch activated the
    /// copy its move prepared. A run that restarted with the copy it kept activates it as it applies
    /// the switch, and one that holds no copy answers that it is missing.
    async fn wait_for_switch_to_this_node(
        &self,
        request: &RemoteActivateOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        self.require_recorded_move_step(&request.step, &request.domain, Some(&request.entity))
            .await?;
        let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
        let mut schedule_rx = self.inner.consensus.subscribe_schedule();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the record is read, so a switch applied after the read wakes the
            // wait.
            drop(schedule_rx.borrow_and_update());
            let Some(record) = self.inner.consensus.unit_record(&request.domain, &moved) else {
                return Err(OwnershipHandoffError::schedule(format!(
                    "{} '{}'{} is absent from the committed schedule",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.unit.label_suffix(),
                )));
            };
            let switched = record.moving.as_ref().is_some_and(|recorded| {
                recorded.unit_move.id == request.step.id && recorded.phase == MovePhase::Switched
            });
            if switched {
                if !record.actual.is_primary_on(&request.destination) {
                    return Err(OwnershipHandoffError::participant(format!(
                        "{} '{}' is not owned by destination node '{}' once move '{}' switched",
                        request.entity.kind.as_str(),
                        request.entity.identifier.as_str(),
                        request.destination,
                        request.step.id
                    )));
                }
                return Ok(());
            }
            let preparing = record.moving.as_ref().is_some_and(|recorded| {
                recorded.unit_move.id == request.step.id && recorded.phase == MovePhase::Preparing
            });
            if !preparing {
                return Err(OwnershipHandoffError::schedule(format!(
                    "{} '{}'{} no longer takes part in move '{}'",
                    request.entity.kind.as_str(),
                    request.entity.identifier.as_str(),
                    request.unit.label_suffix(),
                    request.step.id
                )));
            }
            schedule_rx.changed().await.assured(
                "the consensus observer retains its schedule sender for the server lifetime",
            );
        }
    }

    /// Asks every moved unit's destination to activate the copy it prepared, and answers the units
    /// whose destination holds no copy. The move switched, so a participant that restarted since
    /// it began does not fail the activation: each destination answers by the move's record and
    /// the copy it holds.
    async fn activate_planned_ownership_handoff(
        &self,
        domain: &DomainName,
        handoff: &PlannedOwnershipHandoff,
    ) -> OwnershipHandoffResult<Vec<NodeUnitRef>> {
        let mut missing = Vec::new();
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
            let request = RemoteActivateOwnershipHandoffStateRequest {
                step: handoff.step.clone(),
                source: moved.former_owner.clone(),
                destination: moved.destination.clone(),
                source_incarnation,
                destination_incarnation,
                domain: domain.clone(),
                unit: moved.unit,
                entity: moved.entity.clone(),
                activation_budget: remaining,
            };
            let answer = if request.destination == *self.inner.consensus.local_node_id() {
                self.activate_local_ownership_handoff_state(&request).await
            } else {
                let destination = request.destination.clone();
                self.inner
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
                    ))?
            };
            match answer {
                Ok(()) => {}
                Err(OwnershipHandoffFailure::CopyMissing { .. }) => {
                    missing.push(NodeUnitRef::new(moved.entity.clone(), moved.unit));
                }
                Err(failure) => return Err(OwnershipHandoffError::of_remote_rejection(failure)),
            }
        }
        Ok(missing)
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

    /// Finishes `handoff`'s move once it switched: activates every moved unit on its destination,
    /// records an explicit reset of each unit no copy reached, releases the hold and ends the move.
    /// Answers the units the move reset.
    ///
    /// A destination that does not answer within the move's activation bound fails the command
    /// that waits for it, while the move stays switched: the executor takes it over and keeps
    /// activating it until it can end it.
    pub(in crate::application) async fn finish_planned_ownership_handoff(
        &self,
        domain: &DomainName,
        mut handoff: PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
    ) -> OwnershipHandoffResult<Vec<NodeUnitRef>> {
        handoff.begin_activation_bound();
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .pause_ownership_handoff_activation_if_armed(domain)
            .await;
        let missing = match self
            .activate_planned_ownership_handoff(domain, &handoff)
            .await
        {
            Ok(missing) => missing,
            Err(error) => return Err(Self::leave_move_switched(domain, &handoff, impact, error)),
        };
        if !missing.is_empty() {
            self.reset_units_without_copy(domain, &handoff, &missing)
                .await?;
        }
        // After the resets, which a destination holding no copy waits for before it runs its unit.
        let revision = self.inner.consensus.current_runtime_revision().await;
        if let Err(error) = self
            .wait_for_move_destinations(
                handoff.step.id,
                &handoff.destination_nodes(),
                revision,
                handoff.activation_deadline,
            )
            .await
        {
            return Err(Self::leave_move_switched(domain, &handoff, impact, error));
        }
        let hold_duration = handoff.started_at.elapsed();
        for attempt in handoff.attempts.values() {
            let moved = &attempt.moved;
            info!(
                domain = domain.as_str(),
                kind = moved.entity.kind.as_ref(),
                name = moved.entity.identifier.as_str(),
                unit = ?moved.unit,
                former_owner = %moved.former_owner,
                destination = %moved.destination,
                move_id = %handoff.step.id,
                hold_duration_millis = hold_duration.as_millis(),
                promoted_replica = moved.promoted_replica,
                input_checkpoint_count = attempt.input_checkpoint_count,
                state_transferred = attempt.input_checkpoint_count != 0,
                "planned ownership handoff completed"
            );
        }
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_ownership_handoff_release_if_armed(domain)
            .await;
        let PlannedOwnershipHandoff {
            mut gate,
            tenure,
            step,
            run,
            ..
        } = handoff;
        // Every hold of the move ends with the move's end: once it is recorded, the release asks
        // each participant to end its hold as soon as it applied the end, which the record alone
        // would also do. A move another run already ended, or whose end is left to the executor,
        // keeps its holds until each participant applies that end: the move finished all the same,
        // so the command answers with it.
        match self
            .end_recorded_move(&tenure, domain, step.id, MovePhase::Switched)
            .await
        {
            Ok(Some(revision)) => gate.settle_at(revision),
            Ok(None) => {
                Self::leave_holds_to_the_move_end(gate, impact);
                drop(run);
                return Ok(missing);
            }
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    move_id = %step.id,
                    error = %format_args!("{error:#}"),
                    "the end of a finished move is left to the executor"
                );
                Self::leave_holds_to_the_move_end(gate, impact);
                drop(run);
                return Ok(missing);
            }
        }
        self.release_cluster_entity_gates_and_wait_recording(gate, impact)
            .await
            .map_err(|error| OwnershipHandoffError::transport(format!("{error:#}")))?;
        drop(run);
        Ok(missing)
    }

    /// Gives up `gate`, the hold of a finished move whose end this run did not record: each
    /// participant ends its hold once it applies the move's end, which another run recorded or the
    /// executor records, so no release is sent and none is waited for.
    fn leave_holds_to_the_move_end(
        gate: ClusterEntityGate,
        impact: Option<&TransactionStepImpactRecorder>,
    ) {
        if let (Some(impact), Some(attempt)) = (impact, gate.impact_attempt()) {
            impact.uncertain(
                attempt,
                nervix_models::ImpactDiagnosticKind::Recovery,
                "the move's holds end once each participant applies the move's end",
            );
        }
        drop(gate);
    }

    /// Reports that `handoff`'s move switched but did not finish within its activation bound,
    /// which `error` says why, and answers `error`. The move stays switched with its holds in
    /// place, and the executor takes it over.
    fn leave_move_switched(
        domain: &DomainName,
        handoff: &PlannedOwnershipHandoff,
        impact: Option<&TransactionStepImpactRecorder>,
        error: Report<OwnershipHandoffError>,
    ) -> Report<OwnershipHandoffError> {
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
                "the move stays switched and its executor activates and ends it",
            );
        }
        error
    }

    /// Records an explicit reset of `missing`, units `handoff`'s move switched to destinations that
    /// hold no copy of them, and waits until those destinations applied it, so each starts from the
    /// reset rather than silently empty.
    async fn reset_units_without_copy(
        &self,
        domain: &DomainName,
        handoff: &PlannedOwnershipHandoff,
        missing: &[NodeUnitRef],
    ) -> OwnershipHandoffResult<()> {
        let budget = handoff
            .activation_deadline
            .saturating_duration_since(nervix_primitives::time::Instant::now());
        let recorded = self.inner.consensus.recorded_moves();
        let Some(record) = recorded.moves.get(handoff.step.id).cloned() else {
            return Ok(());
        };
        for unit in missing {
            warn!(
                domain = domain.as_str(),
                kind = unit.node.kind.as_str(),
                name = unit.node.identifier.as_str(),
                move_id = %handoff.step.id,
                "a moved unit's destination holds no copy of its state; recording an explicit reset"
            );
        }
        self.reset_moved_units(&handoff.tenure, &record, handoff.step.id, missing, budget)
            .await
    }

    /// Keeps a switched handoff's hold after this node could not apply its revision, or saw a
    /// participant fail to: the move stays switched, and the executor activates and ends it once
    /// every participant applies it. Each participant ends its hold once it applies the move's end.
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
                move_id = %handoff.step.id,
                hold_duration_millis = hold_duration.as_millis(),
                promoted_replica = moved.promoted_replica,
                error = error.as_str(),
                "planned ownership handoff activation failed; the move's executor finishes it \
                 once every participant applies it"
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
        // The run ends here, so the executor takes the switched move over.
        drop(handoff);
    }
}
