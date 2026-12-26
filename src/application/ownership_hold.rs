//! When this node ends its hold of a planned move.
//!
//! Layer: control plane.
//!
//! - **Owns.** Which coordinator may keep a hold of a planned move on this node, the end of one
//!   its coordinator or that coordinator's successor settled, and the wait until this node runs
//!   what is committed of the move.
//! - **Depends on.** The runtime's entity gate for the holds and what its executions run, consensus
//!   for the committed schedule and the leadership, and the application progress that reports each
//!   installation.
//! - **Must not know.** How a move is planned, prepared, committed or activated.
//!
//! A move's source gives its state away when it is captured, and its destination starts from that
//! capture once the move is committed. Until this node runs what is committed, its hold is what
//! keeps the source from running past the capture and the producers from reaching the source, so
//! the hold lasts exactly that long: no deadline of its own ends it.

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
    EntityGatePurpose, EntityGateRequest as RemoteEntityGateRequest, RemoteOperationFailure,
    RemoteOperationSubject,
};
use nervix_models::{ClusterNodeName, CoordinationIdentity, DomainName, NodeUnitRef};
use nervix_primitives::time::{sleep, timeout_at};
use tracing::{info, warn};

use super::session_service::SessionServiceImpl;
use crate::runtime::{EntityGateLease, EntityGateOperationError, OwnershipHold};

impl SessionServiceImpl {
    /// Refuses `coordination` unless the node this node observes leading issued it: only the leader
    /// coordinates planned moves.
    pub(in crate::application) fn require_leading_coordinator(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
    ) -> Result<(), RemoteOperationFailure> {
        let tenure = self.inner.consensus.current_leader_tenure();
        if let Some(tenure) = tenure
            && tenure.leader_id() == coordination.coordinator()
        {
            return Ok(());
        }
        Err(RemoteOperationFailure::failed(
            RemoteOperationSubject::domain(domain),
            format!(
                "coordination identity '{coordination}' was not issued by the current cluster \
                 leader"
            ),
        ))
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
        if request.purpose == EntityGatePurpose::OwnershipHandoff {
            #[cfg(feature = "testing")]
            self.inner
                .runtime
                .fault_injection()
                .pause_planned_move_hold_request_if_armed(
                    &request.domain,
                    self.inner.consensus.local_node_id(),
                )
                .await;
            let seen_leading = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait for a coordinator this node does not see leading by the time it \
                 asked the hold for",
                timeout_at(
                    lease.deadline,
                    self.wait_for_leading_coordinator(
                        request.coordination.coordinator(),
                        &request.domain,
                    ),
                )
            )
            .await;
            match seen_leading {
                Ok(observed) => observed?,
                Err(_elapsed) => {
                    self.require_leading_coordinator(&request.coordination, &request.domain)?;
                }
            }
        }
        self.inner
            .runtime
            .engage_entity_gate_operation(
                &request.coordination,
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

    /// Ends the hold this node keeps for `coordination`.
    ///
    /// Nothing was proposed under a hold without `settled_at`, so it ends at once. Any other one
    /// ends once this node has applied that revision and runs the held units where the committed
    /// schedule places them: at once when it already does, and otherwise in the background, where
    /// this node keeps the release it took.
    pub(in crate::application) async fn release_local_entity_gate(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        settled_at: Option<u64>,
    ) -> Result<(), Report<EntityGateOperationError>> {
        let runtime = &self.inner.runtime;
        if let Some(settled_at) = settled_at
            && let Some(hold) = runtime.ownership_hold(coordination)
            && &hold.domain == domain
            && !self.ownership_hold_may_end(&hold, settled_at).await
        {
            if runtime.begin_ownership_hold_end(coordination) {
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
        let had_settled_hold =
            settled_at.is_some() && runtime.ownership_hold(coordination).is_some();
        let result = runtime
            .release_entity_gate_operation(coordination, domain)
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

    /// Ends the holds of planned moves that another process than `authority`'s coordinated.
    ///
    /// `authority` leads, and what its predecessors proposed is settled at `settled_at`, so no
    /// coordinator but `authority`'s own process has a move left to commit. A coordinator process
    /// that stopped can end its holds no other way.
    pub(in crate::application) async fn end_ownership_holds_of_former_coordinators(
        &self,
        authority: &CoordinationIdentity,
        settled_at: u64,
    ) {
        for hold in self.inner.runtime.ownership_holds() {
            nervix_primitives::task::consume_budget().await;
            if hold.coordination.same_process_as(authority) {
                continue;
            }
            info!(
                domain = hold.domain.as_str(),
                coordination = %hold.coordination,
                %authority,
                "ending the hold of a planned move whose coordinator no longer leads"
            );
            if let Err(error) = self
                .release_local_entity_gate(&hold.coordination, &hold.domain, Some(settled_at))
                .await
            {
                warn!(
                    domain = hold.domain.as_str(),
                    coordination = %hold.coordination,
                    error = %format_args!("{error:#}"),
                    "failed to end the hold of a planned move whose coordinator no longer leads"
                );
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
            .release_entity_gate_operation(&hold.coordination, &hold.domain)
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
                coordination = %hold.coordination,
                error = %format_args!("{error:#}"),
                "failed to end the settled hold of a planned move"
            );
        }
    }
}

#[cfg(test)]
#[path = "ownership_hold_tests.rs"]
mod tests;
