//! Activating a committed planned ownership handoff and ending its hold.
//!
//! Layer: control plane.
//!
//! - **Owns.** What follows the commit of a planned handoff: the wait until every participant
//!   applied the committed revision, the activation of every moved unit on its destination, a
//!   destination's activation of the state it prepared, and the release of the handoff's hold
//!   with the revision its move is settled at.
//! - **Depends on.** The interconnect to ask each destination to activate, the application
//!   progress every participant reports, and the planned handoff, its gate and its preparations in
//!   the parent module.
//! - **Must not know.** Which schedule change asked for the move, or how the parent plans,
//!   captures, prepares or commits it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use super::*;

impl SessionServiceImpl {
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

        nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, activation)
        )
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
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_ownership_handoff_release_if_armed(domain)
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
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Completes a committed handoff whose activation failed. https://app.clickup.com/t/86bd9gubh", nervix_primitives::time::sleep_until(round_end)) => {}
                () = observer.changed() => {}
            }
        }
    }
}
