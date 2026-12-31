//! The leader's executor of recorded moves.
//!
//! Layer: control plane.
//!
//! - **Owns.** The moves a run of this node carries, the end of a recorded move, the explicit reset
//!   of a moved unit whose copy no node holds, a leadership's takeover of every recorded move no run
//!   of its own carries, and a participant's check that a step names a move its applied record
//!   holds and a leadership it does not know to be over.
//! - **Depends on.** Consensus for each move's record and its steps, the planned ownership handoff
//!   for the activation of a moved unit, and the entity gate's hold of a move.
//! - **Must not know.** Which command asked for a move, or how a node keeps what a move left on it.
//!
//! Every move the cluster records is run by the node that leads. The requester that recorded it
//! runs it in its own task and registers that run here; once the run ends, or the leadership
//! changes, the executor's takeover finishes a move that switched and ends one that did not, so no
//! command has to run for a move to continue.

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

use ahash::RandomState;
use error_stack::{Report, ResultExt as _};
use nervix_consensus::{
    ConsensusConflict, ConsensusError, DomainWriteError, LeaderTenure, LeadershipObservation,
    RaftTopologyWatcher,
};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    OwnershipHandoffFailure,
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainWrites, ModelsWrite, MoveId, MovePhase, MoveRecord,
    MoveStep, MoveWrite, NodeUnitRef, OwnershipStateRecoveryOutcome, OwnershipStateReset,
    OwnershipStateResetCause, UnitWrite,
};
use nervix_primitives::{
    collections::DashMap,
    sync::{Notify, watch},
};
use nervix_recovery::Discarded as _;
use tracing::{debug, info, warn};

use super::{completion::ApplicationProgressObserver, session_service::SessionServiceImpl};
use crate::{
    cluster::ClusterStateWatcher,
    runtime::{OwnershipHandoffError, OwnershipHandoffResult},
};

/// The recorded moves a run of this node carries.
#[derive(Debug, Default)]
pub(in crate::application) struct MoveRuns {
    running: DashMap<MoveId, (), RandomState>,
    /// Wakes the executor once a run ends, so it takes over a move the run left at once.
    ended: Notify,
}

/// One run of a recorded move on this node. The executor leaves the move to it while it lasts, and
/// takes the move over once it ends without ending the move.
pub(in crate::application) struct MoveRun {
    service: SessionServiceImpl,
    id: MoveId,
}

impl Drop for MoveRun {
    fn drop(&mut self) {
        self.service.inner.move_runs.running.remove(&self.id);
        self.service.inner.move_runs.ended.notify_waiters();
    }
}

/// What a destination answered when asked to activate a moved unit's copy.
enum MovedUnitActivation {
    Activated,
    /// The destination holds no copy of the unit, so it does not run it.
    CopyMissing,
}

/// How one attempt to take a move over ended, and so what can clear it when it failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakeoverAttempt {
    /// The move was finished or ended, or no unit holds it any more.
    TookOver,
    /// Consensus refused a write because this node, which still leads, could not confirm its lease.
    /// Only a majority acknowledging it again clears that.
    LeaseUnconfirmed,
    /// The consensus log stayed over its byte cap for the whole admission wait of a write. The next
    /// attempt's write waits for room in the log again.
    LogFull,
    /// Anything else, which one of the takeover's inputs announces clearing.
    Failed,
}

impl TakeoverAttempt {
    /// What the report of a failed attempt says can clear it.
    fn of_failure<C>(error: &Report<C>) -> Self {
        match error.downcast_ref::<ConsensusError>() {
            Some(ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { .. },
            }) => Self::LeaseUnconfirmed,
            Some(ConsensusError::LogRetentionSaturated { .. }) => Self::LogFull,
            Some(_) | None => Self::Failed,
        }
    }
}

/// Why the end of a recorded move did not take effect.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(in crate::application) enum MoveEndError {
    #[error("move '{id}' switched before its end, which was decided while it prepared")]
    Switched { id: MoveId },
    #[error("consensus refused the end of move '{id}'")]
    Refused { id: MoveId },
}

impl SessionServiceImpl {
    /// Registers a run of move `id` on this node, unless a run already carries it.
    pub(in crate::application) fn begin_move_run(&self, id: MoveId) -> Option<MoveRun> {
        match self.inner.move_runs.running.entry(id) {
            nervix_primitives::collections::dash_map::Entry::Occupied(_) => None,
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                entry.insert(());
                Some(MoveRun {
                    service: self.clone(),
                    id,
                })
            }
        }
    }

    /// The leadership this node holds, when it leads.
    fn leading_tenure(&self) -> Option<LeaderTenure> {
        let tenure = self.inner.consensus.current_leader_tenure()?;
        (tenure.leader_id() == self.inner.consensus.local_node_id()).then_some(tenure)
    }

    /// The leadership this node holds once its state holds everything written before it, which a
    /// leader waits for before it acts on the record, or nothing when this node does not lead or
    /// stops leading or stops first. A leader that caught up is answered at once.
    async fn caught_up_leading_tenure(&self) -> Option<LeaderTenure> {
        self.leading_tenure()?;
        nervix_primitives::select! {
            caught_up = self.inner.consensus.caught_up_tenure() => caught_up.ok(),
            _ = self.inner.drain_support_shutdown.cancelled() => None,
        }
    }

    /// Ends move `id` of `domain`, recorded in phase `from`, under `tenure`, and answers the
    /// revision that recorded the end, or nothing when no unit holds the move any more.
    pub(in crate::application) async fn end_recorded_move(
        &self,
        tenure: &LeaderTenure,
        domain: &DomainName,
        id: MoveId,
        from: MovePhase,
    ) -> error_stack::Result<Option<u64>, MoveEndError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let recorded = self.inner.consensus.recorded_moves();
            let Some(record) = recorded.moves.get(id) else {
                return Ok(None);
            };
            if record.phase != from {
                return Err(Report::new(MoveEndError::Switched { id }));
            }
            let moves = record
                .units
                .keys()
                .map(|unit| (unit.clone(), MoveWrite::End { id, from }))
                .collect();
            let writes = DomainWrites {
                models: ModelsWrite::Keep,
                units: BTreeMap::new(),
                moves,
            };
            let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
            let change = inputs.move_step_change(writes);
            // A test build can make the leader refuse the end as a leader whose lease lapsed does:
            // OpenRaft refuses the write before appending it and names no leader.
            #[cfg(feature = "testing")]
            if self.inner.runtime.take_move_end_refusal(domain) {
                return Err(Report::new(self.inner.consensus.lapsed_lease_refusal())
                    .change_context(MoveEndError::Refused { id }));
            }
            match self.inner.consensus.record_move_step(tenure, change).await {
                Ok(revision) => return Ok(Some(revision)),
                // Another write of a unit the end read, such as the switch it raced, changed it
                // first; the end is decided again from the record.
                Err(error) if Self::refused_for_reads(&error) => {}
                Err(error) => {
                    return Err(error.change_context(MoveEndError::Refused { id }));
                }
            }
        }
    }

    /// Whether consensus refused a step of a move because a record it read changed first.
    fn refused_for_reads(error: &Report<ConsensusError>) -> bool {
        matches!(
            error.current_context(),
            ConsensusError::Conflict(ConsensusConflict::DomainReads { .. })
                | ConsensusError::Conflict(ConsensusConflict::DomainWrites {
                    cause: DomainWriteError::MoveNotRecorded { .. },
                })
        )
    }

    /// Records under `tenure` that `units` of move `id` switched without a copy of their state, so
    /// each of them starts on its destination from an explicit reset of every state component its
    /// node keeps, which status output and the move's command report.
    async fn record_moved_unit_resets(
        &self,
        tenure: &LeaderTenure,
        domain: &DomainName,
        id: MoveId,
        units: &[NodeUnitRef],
    ) -> OwnershipHandoffResult<u64> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let inputs = self.inner.consensus.domain_planning_inputs(domain).await;
            let Some(scheduled) = inputs.scheduled() else {
                return Err(OwnershipHandoffError::schedule(format!(
                    "domain '{}' has no committed schedule while move '{id}' resets a unit",
                    domain.as_str()
                )));
            };
            let mut writes = BTreeMap::new();
            for unit in units {
                let Some(placed) = scheduled.placement.unit(unit) else {
                    continue;
                };
                let Some(placed_node) = scheduled.node(&unit.node) else {
                    continue;
                };
                let mut placed = placed.clone();
                let Some(transition) = placed.ownership_transition.as_mut() else {
                    continue;
                };
                if !id.names(transition) {
                    continue;
                }
                transition.state_recovery = OwnershipStateRecoveryOutcome::Reset;
                transition.resets = placed_node
                    .node
                    .ownership_state_components()
                    .into_iter()
                    .map(|component| OwnershipStateReset {
                        component,
                        cause: OwnershipStateResetCause::MissingCheckpoint,
                    })
                    .collect();
                writes.insert(unit.clone(), UnitWrite::Place(Box::new(placed)));
            }
            let change = inputs.move_step_change(DomainWrites {
                models: ModelsWrite::Keep,
                units: writes,
                moves: BTreeMap::new(),
            });
            match self.inner.consensus.record_move_step(tenure, change).await {
                Ok(revision) => return Ok(revision),
                Err(error) if Self::refused_for_reads(&error) => {}
                Err(error) => {
                    return Err(
                        error.change_context(OwnershipHandoffError::Schedule(format!(
                            "failed to record the reset of what move '{id}' could not deliver"
                        ))),
                    );
                }
            }
        }
    }

    /// Asks the destination of `unit`, which move `step` switched, to activate the copy it
    /// prepared, within `budget`.
    async fn activate_moved_unit(
        &self,
        step: &MoveStep,
        record: &MoveRecord,
        unit: &NodeUnitRef,
        budget: Duration,
    ) -> OwnershipHandoffResult<MovedUnitActivation> {
        let unit_move = record.units.get(unit).ok_or_else(|| {
            OwnershipHandoffError::participant(format!(
                "move '{}' does not record {} '{}'",
                step.id,
                unit.node.kind.as_str(),
                unit.node.identifier.as_str()
            ))
        })?;
        let Some(destination) = &unit_move.destination else {
            return Ok(MovedUnitActivation::Activated);
        };
        let request = RemoteActivateOwnershipHandoffStateRequest {
            step: step.clone(),
            source: unit_move.source.node.clone(),
            destination: destination.node.clone(),
            source_incarnation: unit_move.source.incarnation,
            destination_incarnation: destination.incarnation,
            domain: record.domain.clone(),
            entity: unit.node.clone(),
            unit: unit.unit,
            activation_budget: budget,
        };
        let answer = if destination.node == *self.inner.consensus.local_node_id() {
            self.activate_local_ownership_handoff_state(&request).await
        } else {
            let deadline = nervix_primitives::time::Instant::now()
                .checked_add(budget)
                .ok_or_else(|| {
                    OwnershipHandoffError::deadline(
                        "the activation deadline of a moved unit exceeds the runtime instant range",
                    )
                })?;
            self.inner
                .interconnect
                .request_by(
                    &destination.node,
                    request,
                    nervix_interconnect::ExchangeDeadline::OperationCeiling(deadline),
                )
                .await
                .change_context(OwnershipHandoffError::Transport(
                    "activation of a moved unit".to_owned(),
                ))?
        };
        match answer {
            Ok(()) => Ok(MovedUnitActivation::Activated),
            Err(OwnershipHandoffFailure::CopyMissing { .. }) => {
                Ok(MovedUnitActivation::CopyMissing)
            }
            Err(failure) => Err(OwnershipHandoffError::of_remote_rejection(failure)),
        }
    }

    /// Finishes move `id`, which switched: activates every moved unit on its destination, records
    /// an explicit reset of each unit no copy reached, and ends the move. Answers the units it
    /// reset.
    pub(in crate::application) async fn finish_switched_move(
        &self,
        tenure: &LeaderTenure,
        id: MoveId,
        budget: Duration,
    ) -> OwnershipHandoffResult<Vec<NodeUnitRef>> {
        let recorded = self.inner.consensus.recorded_moves();
        let Some(record) = recorded.moves.get(id).cloned() else {
            return Ok(Vec::new());
        };
        if record.phase != MovePhase::Switched {
            return Err(OwnershipHandoffError::schedule(format!(
                "move '{id}' has not switched, so it cannot be finished"
            )));
        }
        let step = MoveStep {
            id,
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at: recorded.revision,
        };
        let mut missing = Vec::new();
        for unit in record.units.keys() {
            nervix_primitives::task::consume_budget().await;
            match self
                .activate_moved_unit(&step, &record, unit, budget)
                .await?
            {
                MovedUnitActivation::Activated => {}
                MovedUnitActivation::CopyMissing => missing.push(unit.clone()),
            }
        }
        if !missing.is_empty() {
            for unit in &missing {
                warn!(
                    domain = record.domain.as_str(),
                    kind = unit.node.kind.as_str(),
                    name = unit.node.identifier.as_str(),
                    move_id = %id,
                    "a moved unit's destination holds no copy of its state; recording an explicit \
                     reset"
                );
            }
            self.reset_moved_units(tenure, &record, id, &missing, budget)
                .await?;
        }
        let revision = self.inner.consensus.current_runtime_revision().await;
        let deadline = Self::move_step_deadline(budget)?;
        self.wait_for_move_destinations(id, &record.destination_nodes(), revision, deadline)
            .await?;
        self.end_recorded_move(tenure, &record.domain, id, MovePhase::Switched)
            .await
            .change_context(OwnershipHandoffError::Schedule(format!(
                "failed to end move '{id}' once it switched"
            )))?;
        Ok(missing)
    }

    /// The instant `budget` from now, by which one step of a move answers.
    fn move_step_deadline(
        budget: Duration,
    ) -> OwnershipHandoffResult<nervix_primitives::time::Instant> {
        nervix_primitives::time::Instant::now()
            .checked_add(budget)
            .ok_or_else(|| {
                OwnershipHandoffError::deadline(
                    "the deadline of a move's step exceeds the runtime instant range",
                )
            })
    }

    /// Waits until every live node of `destinations`, where move `id` placed its units, prepared
    /// runtime revision `revision` or a later one, by `deadline`. A switched move ends only after
    /// this: its end releases every hold the move left, and a node whose hold ends sends what it
    /// held to where the record places the unit, so the node that runs the unit must route by the
    /// switch first. A destination that keeps failing to prepare the revision keeps the move
    /// switched and its holds in place.
    pub(in crate::application) async fn wait_for_move_destinations(
        &self,
        id: MoveId,
        destinations: &BTreeSet<ClusterNodeName>,
        revision: u64,
        deadline: nervix_primitives::time::Instant,
    ) -> OwnershipHandoffResult<()> {
        let applied = super::completion::wait_for_application_revision(
            self.barrier_node(),
            revision,
            super::completion::ApplicationRevisionPhase::RuntimePrepared,
            super::completion::ApplicationRevisionParticipants::LiveAmong(destinations),
            deadline,
        )
        .await;
        match applied {
            Ok(()) => Ok(()),
            // The preparation's own report beneath this context names who did not apply it.
            Err(incomplete) => Err(incomplete.preparation_error(revision).change_context(
                OwnershipHandoffError::Participant(format!(
                    "the destinations of move '{id}' did not prepare revision {revision}"
                )),
            )),
        }
    }

    /// Records an explicit reset of `units`, which move `id` switched to destinations holding no
    /// copy of them, and waits within `budget` until those destinations applied it, so each starts
    /// from the reset rather than silently empty.
    pub(in crate::application) async fn reset_moved_units(
        &self,
        tenure: &LeaderTenure,
        record: &MoveRecord,
        id: MoveId,
        units: &[NodeUnitRef],
        budget: Duration,
    ) -> OwnershipHandoffResult<()> {
        let revision = self
            .record_moved_unit_resets(tenure, &record.domain, id, units)
            .await?;
        let deadline = Self::move_step_deadline(budget)?;
        let mut destinations = BTreeSet::new();
        for unit in units {
            let Some(unit_move) = record.units.get(unit) else {
                continue;
            };
            if let Some(destination) = &unit_move.destination {
                destinations.insert(destination.node.clone());
            }
        }
        self.wait_for_move_destinations(id, &destinations, revision, deadline)
            .await
    }

    /// Takes over every move the cluster records that no run of this node carries, while this node
    /// leads: a move that switched is finished, and one that did not is ended without switching, so
    /// its source keeps its units and every copy of it goes, unless the command that asked for it
    /// still applies, whose resumed run continues it. A takeover that fails is tried again once an
    /// input that can clear its failure changes. The executor reads the record again when it
    /// changes, when a run ends, when leadership changes and when a command execution changes,
    /// which is how this node finds the moves it has to take over once it starts to lead.
    pub(in crate::application) async fn run_recorded_move_executor(&self) {
        let mut schedule = self.inner.consensus.subscribe_schedule();
        let mut topology = self.inner.consensus.subscribe_topology();
        let mut commands = self.inner.consensus.subscribe_command_executions();
        let mut admission_stopped = self.inner.admission_shutdown.is_cancelled();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.inner.drain_support_shutdown.is_cancelled() {
                return;
            }
            // Registered before the record is read, so a run that ends after the read wakes the
            // wait below.
            let run_ended = self.inner.move_runs.ended.notified();
            let mut run_ended = std::pin::pin!(run_ended);
            run_ended.as_mut().enable();
            drop(schedule.borrow_and_update());
            drop(commands.borrow_and_update());
            if let Some(tenure) = self.caught_up_leading_tenure().await {
                let recorded = self.inner.consensus.recorded_moves();
                for (id, record) in recorded.moves.iter() {
                    nervix_primitives::task::consume_budget().await;
                    if self.continued_by_its_command(record).await {
                        continue;
                    }
                    let Some(run) = self.begin_move_run(*id) else {
                        continue;
                    };
                    let service = self.clone();
                    let tenure = tenure.clone();
                    let id = *id;
                    let domain = record.domain.clone();
                    let phase = record.phase;
                    // Ending an unswitched move lifts the holds that keep records waiting on its
                    // participants, which this node's own save can wait for after service work ends.
                    self.inner
                        .hold_endings
                        .spawn(&self.inner.drain_support_shutdown, async move {
                            service.take_over_move(run, tenure, domain, id, phase).await;
                        });
                }
            }
            nervix_primitives::select! {
                biased;
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                _ = self.inner.admission_shutdown.cancelled(), if !admission_stopped => {
                    admission_stopped = true;
                }
                () = run_ended => {}
                changed = schedule.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                changed = topology.changed() => {
                    if !changed {
                        return;
                    }
                }
                changed = commands.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Whether `record` is a move the command that asked for it continues: one that has not
    /// switched, of a command that still applies. The leader resumes such a command, and its run
    /// takes the move up under the leader's own leadership, so no lagging node holds up an end and
    /// a new begin. A move whose command ended, or whose leader is turning off and will not resume
    /// commands any more, is ended by the executor.
    async fn continued_by_its_command(&self, record: &nervix_models::MoveRecord) -> bool {
        if record.phase != MovePhase::Preparing || self.inner.admission_shutdown.is_cancelled() {
            return false;
        }
        let Some(origin) = record.origin() else {
            return false;
        };
        let execution = self.inner.consensus.current_command_execution(origin).await;
        execution.is_some_and(|execution| execution.is_applying())
    }

    /// Waits until no unit of `domain` takes part in a recorded move, or until this node stops: a
    /// move recorded later for a unit waits for the earlier one to end, which the run that carries
    /// it or the executor brings about. A move that has not switched and that `origin` asked for is
    /// left out: the run of `origin`'s command waiting here continues or ends it itself.
    pub(in crate::application) async fn wait_for_domain_moves_to_end(
        &self,
        domain: &DomainName,
        origin: Option<&nervix_models::CommandExecutionReference>,
    ) {
        let mut schedule = self.inner.consensus.subscribe_schedule();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the record is read, so an end applied after the read wakes the
            // wait below.
            drop(schedule.borrow_and_update());
            let recorded = self.inner.consensus.recorded_moves();
            if !Self::waits_for_a_domain_move(&recorded.moves, domain, origin) {
                return;
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                changed = schedule.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Whether `recorded` holds a move of `domain` that a run of `origin`'s command waits for.
    fn waits_for_a_domain_move(
        recorded: &nervix_models::RecordedMoves,
        domain: &DomainName,
        origin: Option<&nervix_models::CommandExecutionReference>,
    ) -> bool {
        if !recorded.moves_domain(domain) {
            return false;
        }
        for (_, record) in recorded.iter() {
            if &record.domain != domain {
                continue;
            }
            let continued = record.phase == MovePhase::Preparing
                && origin.is_some()
                && record.origin() == origin;
            if !continued {
                return true;
            }
        }
        false
    }

    /// Finishes or ends move `id`, which no run of this node carried, under `tenure`. A takeover
    /// that fails keeps its run, so the executor starts no second takeover of the move meanwhile,
    /// and tries again once what can clear its failure happened. A write the lease refused is
    /// proposed again only once a majority acknowledged this node since the refusal, and one that
    /// found the log full at once, its write waiting for room. Any other failure is tried again once
    /// one of the takeover's inputs changed. It ends once the move ends, once this node stops, or
    /// once `tenure` ends, and the next leader then takes the move over from the record.
    async fn take_over_move(
        &self,
        run: MoveRun,
        tenure: LeaderTenure,
        domain: DomainName,
        id: MoveId,
        phase: MovePhase,
    ) {
        // Subscribed once, before the first attempt reads anything, so an input that changes after
        // an attempt read it wakes the wait for the next attempt.
        let mut retry_inputs = self.takeover_retry_inputs().await;
        let mut phase = phase;
        loop {
            nervix_primitives::task::consume_budget().await;
            // The run is kept while the takeover waits: ending it at once would have the executor
            // try again with nothing changed.
            match self.attempt_takeover(&tenure, &domain, id, phase).await {
                TakeoverAttempt::TookOver => break,
                TakeoverAttempt::LeaseUnconfirmed => {
                    // Read after the refusal, so a write is never proposed twice under one
                    // acknowledgement: a lease the refusal found unconfirmed reads as none, and
                    // one renewed since is waited past.
                    let refused = self.inner.consensus.current_writable_tenure();
                    nervix_primitives::select! {
                        _ = self.inner.drain_support_shutdown.cancelled() => {}
                        renewed = self.inner.consensus.wait_for_write_after_refusal(
                            tenure.term(),
                            refused.as_ref(),
                        ) => {
                            renewed.discarded(
                                "a tenure that ended is read from the leadership right below",
                            );
                        }
                    }
                }
                TakeoverAttempt::LogFull => {}
                TakeoverAttempt::Failed => {
                    self.wait_for_takeover_retry_input(&mut retry_inputs).await;
                }
            }
            if self.inner.drain_support_shutdown.is_cancelled()
                || self.inner.consensus.observed_end_of(&tenure).is_some()
            {
                // The next leader takes the move over from the record.
                break;
            }
            match self.inner.consensus.recorded_moves().moves.get(id) {
                Some(record) => phase = record.phase,
                None => break,
            }
        }
        drop(run);
    }

    /// One attempt to take over move `id` in `phase`, and how it ended.
    async fn attempt_takeover(
        &self,
        tenure: &LeaderTenure,
        domain: &DomainName,
        id: MoveId,
        phase: MovePhase,
    ) -> TakeoverAttempt {
        match phase {
            MovePhase::Preparing => match self
                .end_recorded_move(tenure, domain, id, MovePhase::Preparing)
                .await
            {
                Ok(_) => {
                    info!(
                        domain = domain.as_str(),
                        move_id = %id,
                        "ended a recorded move that no run carried before it switched"
                    );
                    TakeoverAttempt::TookOver
                }
                Err(error) => {
                    debug!(
                        domain = domain.as_str(),
                        move_id = %id,
                        error = %format_args!("{error:#}"),
                        "the takeover of a recorded move that prepared will be tried again"
                    );
                    TakeoverAttempt::of_failure(&error)
                }
            },
            MovePhase::Switched => {
                let budget = self.inner.runtime.entity_gate_deadline();
                match self.finish_switched_move(tenure, id, budget).await {
                    Ok(_) => {
                        info!(
                            domain = domain.as_str(),
                            move_id = %id,
                            "finished a recorded move that no run carried after it switched"
                        );
                        TakeoverAttempt::TookOver
                    }
                    Err(error) => {
                        debug!(
                            domain = domain.as_str(),
                            move_id = %id,
                            error = %format_args!("{error:#}"),
                            "the takeover of a recorded move that switched will be tried again"
                        );
                        TakeoverAttempt::of_failure(&error)
                    }
                }
            }
        }
    }

    /// The inputs whose change can clear a takeover that failed.
    async fn takeover_retry_inputs(&self) -> TakeoverRetryInputs<'_> {
        let mut progress = self.inner.application_progress.observer();
        drop(progress.observe());
        TakeoverRetryInputs {
            schedule: self.inner.consensus.subscribe_schedule(),
            topology: self.inner.consensus.subscribe_topology(),
            cluster: self.inner.cluster.subscribe_state_changes().await,
            progress,
        }
    }

    /// Waits until one of `inputs` changes after it was subscribed, or until this node stops.
    async fn wait_for_takeover_retry_input(&self, inputs: &mut TakeoverRetryInputs<'_>) {
        let TakeoverRetryInputs {
            schedule,
            topology,
            cluster,
            progress,
        } = inputs;
        let cluster_change = cluster.wait_for_change_or_next_unavailability();
        // A closed input means its owner stopped with the node, so it ends the wait as well: the
        // executor then stops on the same closed input instead of trying again.
        nervix_primitives::select! {
            _ = self.inner.drain_support_shutdown.cancelled() => {}
            _ = schedule.changed() => {}
            _ = topology.changed() => {}
            () = cluster_change => {}
            () = progress.changed() => {}
        }
    }

    /// What the moves the command executing under `origin` asked for made, once none of them is
    /// recorded switched: the executor finishes a move that switched. A move that has not switched
    /// is left to the run of the command that waits here, which continues it.
    pub(in crate::application) async fn ended_moves_of(
        &self,
        origin: &nervix_models::CommandExecutionReference,
    ) -> Vec<nervix_models::EndedMove> {
        let mut schedule = self.inner.consensus.subscribe_schedule();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the record is read, so an end applied after the read wakes the
            // wait below.
            drop(schedule.borrow_and_update());
            let recorded = self.inner.consensus.recorded_moves();
            if !Self::asked_a_switched_move(&recorded.moves, origin) {
                return self.inner.consensus.ended_moves(origin);
            }
            nervix_primitives::select! {
                _ = self.inner.drain_support_shutdown.cancelled() => {
                    return self.inner.consensus.ended_moves(origin);
                }
                changed = schedule.changed() => {
                    if changed.is_err() {
                        return self.inner.consensus.ended_moves(origin);
                    }
                }
            }
        }
    }

    /// Whether `recorded` holds a switched move that the command executing under `origin` asked
    /// for.
    fn asked_a_switched_move(
        recorded: &nervix_models::RecordedMoves,
        origin: &nervix_models::CommandExecutionReference,
    ) -> bool {
        for (_, record) in recorded.asked_moves(origin) {
            if record.phase == MovePhase::Switched {
                return true;
            }
        }
        false
    }

    /// Refuses `step` unless this node's applied record holds its move in `domain`, for a unit of
    /// `entity` when one is named, and the leadership that sent it is not one this node knows to
    /// be over.
    pub(in crate::application) async fn require_recorded_move_step(
        &self,
        step: &MoveStep,
        domain: &DomainName,
        entity: Option<&nervix_models::NodeRef>,
    ) -> OwnershipHandoffResult<()> {
        if let Some(tenure) = self.inner.consensus.current_leader_tenure() {
            let superseded = tenure.term() > step.term
                || (tenure.term() == step.term && tenure.leader_id() != &step.leader);
            if superseded {
                return Err(OwnershipHandoffError::participant(format!(
                    "{step} comes from a leadership this node knows to be over"
                )));
            }
        }
        if !self
            .inner
            .consensus
            .wait_until_applied(step.recorded_at)
            .await
        {
            return Err(OwnershipHandoffError::participant(format!(
                "this node stopped before it applied the record of {step}"
            )));
        }
        let recorded = self.inner.consensus.recorded_moves();
        let recorded_here = recorded.moves.get(step.id).is_some_and(|record| {
            &record.domain == domain && entity.is_none_or(|entity| record.moves_node(entity))
        });
        if !recorded_here {
            return Err(OwnershipHandoffError::participant(format!(
                "this node's applied record does not hold {step} in domain '{}'",
                domain.as_str()
            )));
        }
        Ok(())
    }
}

/// What can clear a takeover that failed for any cause but a refusal of its lease or a full log,
/// subscribed before the takeover reads anything:
///
/// - the record, when another step of the move or another move of its units is recorded;
/// - Raft's view of the cluster, when leadership, its term or the voters change, as when a lost
///   quorum returns or this node stops leading;
/// - the cluster's live state, when a participant joins, leaves, returns with another run or
///   becomes unavailable; it also changes as members gossip, so a takeover that fails for another
///   cause is tried again about once a gossip round;
/// - the application progress this node holds, when a participant reports that it prepared or
///   applied another revision.
struct TakeoverRetryInputs<'a> {
    schedule: watch::Receiver<u64>,
    topology: RaftTopologyWatcher,
    cluster: ClusterStateWatcher<'a>,
    progress: ApplicationProgressObserver,
}

#[cfg(test)]
#[path = "recorded_move_tests.rs"]
mod tests;
