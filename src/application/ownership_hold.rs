//! When this node ends its hold of a recorded move.
//!
//! Layer: control plane.
//!
//! - **Owns.** Which leadership may take a hold of a recorded move on this node, the end of a hold
//!   its move's executor released or its move's record no longer holds, and the wait until this
//!   node runs what is committed of the move.
//! - **Depends on.** The runtime's entity gate for the holds and what its executions run, consensus
//!   for each move's record, the committed schedule and the leadership, and the application
//!   progress that reports each installation.
//! - **Must not know.** How a move is planned, prepared, switched or activated.
//!
//! A move's source gives its state away when it is captured, and its destination starts from that
//! capture once the move switched. Until this node runs what is committed, its hold is what keeps
//! the source from running past the capture and the producers from reaching the source, so the hold
//! lasts exactly that long: no deadline of its own ends it once a drain took it up, and the move's
//! record ends it whichever leader wrote the move's end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::LeadershipObservation;
use nervix_interconnect::{
    EntityGateRequest as RemoteEntityGateRequest, RemoteOperationFailure, RemoteOperationSubject,
};
use nervix_models::{ClusterNodeName, DomainName, GateOperation, NodeUnitRef};
use nervix_primitives::time::{sleep, timeout_at};
use tracing::{debug, warn};

use super::session_service::SessionServiceImpl;
use crate::{
    registry::PlannedClusterRevision,
    runtime::{EntityGateLease, EntityGateOperationError, OwnershipHold},
};

impl SessionServiceImpl {
    /// Refuses `held_for` unless it is a step of a recorded move from the leadership this node sees
    /// leading: only the executor of the leader runs a recorded move, and only it takes a hold of
    /// one up.
    pub(in crate::application) fn require_leading_move_holder(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
    ) -> Result<(), RemoteOperationFailure> {
        let refused = |reason: String| {
            Err(RemoteOperationFailure::failed(
                RemoteOperationSubject::domain(domain),
                reason,
            ))
        };
        let GateOperation::Move(step) = held_for else {
            return refused(format!(
                "the hold of an ownership handoff is kept for a recorded move, not for {held_for}"
            ));
        };
        match self.inner.consensus.current_leader_tenure() {
            Some(tenure) if tenure.leader_id() == &step.leader && tenure.term() == step.term => {
                Ok(())
            }
            _ => refused(format!(
                "{step} was not sent by the leadership this node sees leading"
            )),
        }
    }

    /// Resolves once this node observes `coordinator` leading. A question only the leader may ask
    /// waits here rather than being refused: this node's view of an election can lag the
    /// coordinator's own, and a coordinator that no longer leads withdraws its question as its
    /// operation ends. Refuses only once this node's observation of the leadership ends.
    pub(in crate::application) async fn wait_for_leading_coordinator(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
    ) -> Result<(), RemoteOperationFailure> {
        let mut topology = self.inner.consensus.subscribe_topology();
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(tenure) = topology.leader_tenure()
                && tenure.leader_id() == coordinator
            {
                return Ok(());
            }
            if !topology.changed().await {
                return Err(RemoteOperationFailure::failed(
                    RemoteOperationSubject::domain(domain),
                    "this node stopped observing the cluster leadership",
                ));
            }
        }
    }

    /// Resolves with what this node observes of the leadership once `coordinator` can no longer be
    /// answered as the leader: another node leads, or this node stopped observing. What only the
    /// leader may ask waits at every other node from then on, so the operation that asks for it
    /// takes its questions back. An election that nobody won yet decides nothing, because
    /// `coordinator` can win it again.
    pub(in crate::application) async fn wait_for_successor_of(
        &self,
        coordinator: &ClusterNodeName,
    ) -> LeadershipObservation {
        let mut topology = self.inner.consensus.subscribe_topology();
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(tenure) = topology.leader_tenure()
                && tenure.leader_id() != coordinator
            {
                return LeadershipObservation::Leader(tenure.leader_id().clone());
            }
            if !topology.changed().await {
                return LeadershipObservation::NoLeader;
            }
        }
    }

    /// Engages the hold another node asks this one to keep.
    ///
    /// Only the leader coordinates planned moves, so the hold of one waits until this node sees the
    /// asking node leading: a leader asks as soon as it leads, and this node can learn of its
    /// election later. A node that is not seen leading before the time it asked the hold for ends
    /// is refused. The asking node's own end of its request ends the wait too, since the transport
    /// then drops this answer.
    pub(in crate::application) async fn engage_requested_entity_gate(
        &self,
        request: &RemoteEntityGateRequest,
        lease: EntityGateLease<'_>,
    ) -> Result<(), RemoteOperationFailure> {
        if request.purpose.is_ownership_handoff() {
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .fault_injection()
                .pause_planned_move_hold_request_if_armed(
                    &request.domain,
                    self.inner.consensus.local_node_id(),
                )
                .await;
            if let GateOperation::Move(step) = &request.operation {
                // Applying the move's record shows this node the leadership that recorded it.
                self.require_recorded_move_step(step, &request.domain, None)
                    .await
                    .map_err(|error| {
                        RemoteOperationFailure::failed(
                            RemoteOperationSubject::domain(&request.domain),
                            format!("{error:#}"),
                        )
                    })?;
                // The leader asks as soon as it leads, and this node can learn of its election
                // later, so the hold waits to see it leading until the time it asked the hold for.
                let seen_leading = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait for a coordinator this node does not see leading by the time \
                     it asked the hold for",
                    timeout_at(
                        lease.deadline,
                        self.wait_for_leading_coordinator(&step.leader, &request.domain),
                    )
                )
                .await;
                if let Ok(observed) = seen_leading {
                    observed?;
                }
            }
            self.require_leading_move_holder(&request.operation, &request.domain)?;
        }
        // A returning server takes part in a statement's entity gate only after it is admitted
        // and has completed its initial post-return installation through the statement's base
        // revision, so it cannot close a relay while still running an ingestor that a change
        // committed while it was away already dropped. An already-admitted server that has
        // already prepared a revision in its current admission generation does not stall here
        // if another domain fails an entity swap or its installation is transiently lagging.
        if let Some(required_revision) = request.required_revision
            && required_revision > 0
            && (!self
                .inner
                .runtime_admission
                .verify_still_admitted(&self.inner.consensus)
                || self
                    .inner
                    .application_progress
                    .local()
                    .runtime_prepared
                    .is_none())
        {
            let ready = async {
                let mut admitted = self.inner.runtime_admission.subscribe_admitted();
                let mut progress = self.inner.application_progress.subscribe_local();
                loop {
                    nervix_primitives::task::consume_budget().await;
                    drop(admitted.borrow_and_update());
                    let local = progress.borrow_and_update().clone();
                    if self
                        .inner
                        .runtime_admission
                        .verify_still_admitted(&self.inner.consensus)
                        && local
                            .runtime_prepared
                            .is_some_and(|prepared| prepared >= required_revision)
                    {
                        return Ok(());
                    }
                    nervix_primitives::select! {
                        biased;
                        _ = self.inner.drain_support_shutdown.cancelled() => {
                            return Err(RemoteOperationFailure::failed(
                                RemoteOperationSubject::domain(&request.domain),
                                "server stopped while waiting to install the base revision for \
                                 entity gate engagement",
                            ));
                        }
                        changed = admitted.changed() => {
                            if changed.is_err() {
                                return Err(RemoteOperationFailure::failed(
                                    RemoteOperationSubject::domain(&request.domain),
                                    "runtime admission watch closed before entity gate engagement",
                                ));
                            }
                        }
                        changed = progress.changed() => {
                            if changed.is_err() {
                                return Err(RemoteOperationFailure::failed(
                                    RemoteOperationSubject::domain(&request.domain),
                                    "application progress watch closed before entity gate engagement",
                                ));
                            }
                        }
                    }
                }
            };
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds waiting for a returning server to install the statement's base revision \
                 by the entity gate lease",
                timeout_at(lease.deadline, ready)
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    return Err(RemoteOperationFailure::failed(
                        RemoteOperationSubject::domain(&request.domain),
                        format!(
                            "node '{}' has not yet installed base revision {required_revision} \
                             required to engage the entity gate",
                            self.inner.consensus.local_node_id()
                        ),
                    ));
                }
            }
        }
        self.inner
            .runtime
            .engage_entity_gate_operation(
                &request.operation,
                &request.domain,
                &request.relays,
                &request.targets,
                request.purpose,
                lease,
            )
            .await
            .map_err(|error| {
                error
                    .current_context()
                    .as_remote_failure(RemoteOperationSubject::domain(&request.domain))
            })
    }

    /// Ends the hold this node keeps for `held_for`.
    ///
    /// A hold released without `settled_at` ends at once. Any other one ends once this node has
    /// applied that revision and runs the held units where the committed schedule places them: at
    /// once when it already does, and otherwise in the background, where this node keeps the
    /// release it took.
    pub(in crate::application) async fn release_local_entity_gate(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        settled_at: Option<u64>,
    ) -> Result<(), Report<EntityGateOperationError>> {
        let runtime = &self.inner.runtime;
        if let Some(settled_at) = settled_at
            && let Some(hold) = runtime.ownership_hold(held_for)
            && &hold.domain == domain
            && !self.ownership_hold_may_end(&hold, settled_at).await
        {
            if runtime.begin_ownership_hold_end(held_for) {
                let service = self.clone();
                self.inner
                    .hold_endings
                    .spawn(&self.inner.drain_support_shutdown, async move {
                        service
                            .end_ownership_hold_once_settled(hold, settled_at)
                            .await;
                    });
            }
            return Ok(());
        }
        #[cfg(feature = "testing")]
        let had_settled_hold = settled_at.is_some() && runtime.ownership_hold(held_for).is_some();
        let result = runtime
            .release_entity_gate_operation(held_for, domain)
            .await;
        #[cfg(feature = "testing")]
        if had_settled_hold && result.is_ok() {
            runtime.fault_injection().record_ownership_handoff_release(
                domain,
                self.inner.consensus.local_node_id(),
                crate::OwnershipHandoffReleaseEvent::HoldEnded,
            );
        }
        result
    }

    /// Ends every hold of a recorded move this node keeps once its applied record no longer holds
    /// the move, whichever leader wrote the move's end, from the moment this node applies it.
    /// A hold this node took before it applied the move's begin is left alone until it has.
    pub(in crate::application) async fn run_recorded_move_hold_ends(&self) {
        let mut applied = self.inner.consensus.subscribe_applied();
        let mut last_reconciled_term = 0;
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the record is read, so an end applied after the read wakes the
            // wait below.
            drop(applied.borrow_and_update());
            let recorded = self.inner.consensus.recorded_moves();
            for hold in self.inner.runtime.ownership_holds() {
                nervix_primitives::task::consume_budget().await;
                let GateOperation::Move(step) = &hold.held_for else {
                    continue;
                };
                if recorded.revision < step.recorded_at || recorded.moves.contains(step.id) {
                    continue;
                }
                debug!(
                    domain = hold.domain.as_str(),
                    move_id = %step.id,
                    "ending the hold of a move that is no longer recorded"
                );
                if let Err(error) = self
                    .release_local_entity_gate(
                        &hold.held_for,
                        &hold.domain,
                        Some(recorded.revision),
                    )
                    .await
                {
                    warn!(
                        domain = hold.domain.as_str(),
                        move_id = %step.id,
                        error = %format_args!("{error:#}"),
                        "failed to end the hold of a move that is no longer recorded"
                    );
                }
            }
            if let Some(applied_term) = self.inner.consensus.last_applied_term()
                && applied_term > last_reconciled_term
            {
                let schedule = self.inner.consensus.current_schedule().await;
                match PlannedClusterRevision::of(&schedule) {
                    Ok(revision_plan) => {
                        match self
                            .inner
                            .runtime
                            .reconcile_forced_recovery_acknowledgement_holds_for_applied_term(
                                applied_term,
                                &revision_plan,
                            )
                            .await
                        {
                            Ok(_) => last_reconciled_term = applied_term,
                            Err(error) => warn!(
                                applied_term,
                                error = %format_args!("{error:#}"),
                                "failed to reconcile forced-recovery acknowledgement holds for \
                                 the applied Raft term"
                            ),
                        }
                    }
                    Err(error) => warn!(
                        applied_term,
                        error = %format_args!("{error:#}"),
                        "could not plan committed schedule while reconciling forced-recovery \
                         acknowledgement holds"
                    ),
                }
            }
            nervix_primitives::select! {
                biased;
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                changed = applied.changed() => changed.assured(
                    "the consensus observer retains its applied-revision sender for the server \
                     lifetime",
                ),
            }
        }
    }

    /// Whether `hold`, whose move is settled at `settled_at`, keeps nothing apart any more: this
    /// node has applied that revision, and runs every held unit where the committed schedule places
    /// it.
    async fn ownership_hold_may_end(&self, hold: &OwnershipHold, settled_at: u64) -> bool {
        if self.inner.consensus.current_revision().await < settled_at {
            return false;
        }
        let Some(running) = self
            .inner
            .runtime
            .running_unit_owners(&hold.domain, &hold.targets)
        else {
            return true;
        };
        let schedule = self.inner.consensus.current_schedule().await;
        let committed: BTreeMap<NodeUnitRef, Option<ClusterNodeName>> =
            match schedule.domain(&hold.domain) {
                Some(scheduled) => scheduled.placement.unit_owners(&hold.targets),
                None => BTreeMap::new(),
            };
        running == committed
    }

    /// Waits until `hold` may end, and ends it. A stopping node goes on waiting while it saves and
    /// moves its work, which the hold can keep in motion; terminal teardown ends the wait, and every
    /// hold with it.
    async fn end_ownership_hold_once_settled(&self, hold: OwnershipHold, settled_at: u64) {
        let mut applied = self.inner.consensus.subscribe_applied();
        let mut progress = self.inner.application_progress.observer();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Marked seen before the hold is judged, so whatever changes after that wakes the wait.
            drop(applied.borrow_and_update());
            drop(progress.observe());
            if self.ownership_hold_may_end(&hold, settled_at).await {
                break;
            }
            // An installation that fails part way may have brought this domain to the committed
            // schedule without recording progress, which the poll observes.
            let poll = self.cluster_parameters().ownership_handoff_poll_interval();
            nervix_primitives::select! {
                biased;
                _ = self.inner.drain_support_shutdown.cancelled() => return,
                changed = applied.changed() => changed.assured(
                    "the consensus observer retains its applied-revision sender for the server \
                     lifetime",
                ),
                () = progress.changed() => {}
                _ = nervix_primitives::expect_lint!(nervix::undeclared_timer, "A participant ends its hold once it runs the committed schedule. https://app.clickup.com/t/86bd9gubh", sleep(poll)) => {}
            }
        }
        let result = self
            .inner
            .runtime
            .release_entity_gate_operation(&hold.held_for, &hold.domain)
            .await;
        #[cfg(feature = "testing")]
        if result.is_ok() {
            self.inner
                .runtime
                .fault_injection()
                .record_ownership_handoff_release(
                    &hold.domain,
                    self.inner.consensus.local_node_id(),
                    crate::OwnershipHandoffReleaseEvent::HoldEnded,
                );
        }
        if let Err(error) = result {
            warn!(
                domain = hold.domain.as_str(),
                held_for = %hold.held_for,
                error = %format_args!("{error:#}"),
                "failed to end the settled hold of a planned move"
            );
        }
    }
}

#[cfg(test)]
#[path = "ownership_hold_tests.rs"]
mod tests;
