//! The counts a description shows for each unit, whichever kind of state the unit keeps.
//!
//! Layer: control plane.
//! - **Owns.** Asking a unit's owner for its counts, what a node checks before it counts a unit it
//!   was asked for, and the lines that show the counts.
//! - **Depends on.** The committed schedule, the count messages between nodes and typed outcomes.
//! - **Must not know.** How any kind of state is held or measured, or the order a description's
//!   parts are written in.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use nervix_client_wire::DescribeUnitResult;
use nervix_interconnect::{InterconnectRequest, StateCountsResponse};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, DomainName, NodeRef, NodeUnitRef, StateInspectionCounts,
    StateInspectionRejection, Unit,
};

use super::{describe_stream::UnitSummary, inspection_pages::inspection_refusal};
use crate::application::session_service::SessionServiceImpl;

/// One unit a node is asked to count.
pub(super) struct CountedUnit<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) entity: &'a NodeRef,
    pub(super) unit: Unit,
    /// The committed state the reader planned under.
    pub(super) control_revision: u64,
    /// The process the reader asks.
    pub(super) target: &'a ClusterNodeIdentity,
}

/// How a description writes the counts of one unit.
pub(super) struct CountLabels<'a> {
    /// What each line begins with.
    pub(super) prefix: &'a str,
    /// What the entity's kind calls its rows.
    pub(super) rows: &'static str,
}

impl SessionServiceImpl {
    /// Refuses a count this node cannot give: another process was asked for it, this node has
    /// applied another committed state than the reader planned under or not installed the unit as
    /// that state places it, or the unit runs elsewhere.
    pub(super) async fn check_counted_unit(
        &self,
        counted: CountedUnit<'_>,
    ) -> Result<(), StateInspectionRejection> {
        let CountedUnit {
            domain,
            entity,
            unit,
            control_revision,
            target,
        } = counted;
        #[cfg(feature = "testing")]
        self.inner
            .runtime
            .fault_injection()
            .pause_state_count_answer_if_armed(
                nervix_models::DomainNodeRef::node_in(
                    domain.clone(),
                    entity.kind,
                    entity.identifier.clone(),
                ),
                unit,
            )
            .await;
        if *target != self.local_run() {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let state = self.inner.consensus.current_runtime_state().await;
        if state.revision != control_revision {
            return Err(StateInspectionRejection::NotReady);
        }
        let scheduled = state
            .schedule
            .domain(domain)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        let node = scheduled
            .node(entity)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        if !node.unit_executes_on(unit, self.inner.consensus.local_node_id()) {
            return Err(StateInspectionRejection::OwnerUnavailable);
        }
        let placed = node
            .placement
            .unit(unit)
            .ok_or(StateInspectionRejection::OwnerUnavailable)?;
        let unit = NodeUnitRef::new(entity.clone(), unit);
        if !self.inner.runtime.has_installed_unit(domain, &unit, placed) {
            return Err(StateInspectionRejection::NotReady);
        }
        Ok(())
    }

    /// The counts `owner` answers `request` with. The owner is waited for as long as it lives:
    /// liveness and membership end the exchange once it is gone, and nothing else does.
    pub(super) async fn remote_counts<R>(
        &self,
        owner: &ClusterNodeName,
        request: R,
    ) -> Result<StateInspectionCounts, StateInspectionRejection>
    where
        R: InterconnectRequest<Response = StateCountsResponse>,
    {
        match self.inner.interconnect.request(owner, request).await {
            Ok(response) => response.result,
            Err(error) => Err(inspection_refusal(
                error,
                StateInspectionRejection::OwnerUnavailable,
            )),
        }
    }
}

impl UnitSummary {
    /// What a description shows of `unit`: a line for each of its counts, or why it has none.
    pub(super) fn counted(
        unit: Unit,
        owner: Option<ClusterNodeName>,
        labels: CountLabels<'_>,
        counts: Result<StateInspectionCounts, StateInspectionRejection>,
    ) -> Self {
        let CountLabels { prefix, rows } = labels;
        let mut lines = Vec::new();
        let result = match counts {
            Ok(counts) => {
                lines.push(format!("{prefix}branches: {}", counts.branches));
                lines.push(format!("{prefix}{rows}: {}", counts.rows));
                lines.push(format!("{prefix}state bytes: {}", counts.bytes));
                if let Some(memory) = counts.resident_memory {
                    lines.push(format!(
                        "{prefix}private state bytes: {}",
                        memory.private_bytes
                    ));
                    lines.push(format!(
                        "{prefix}shared memory held by node: {}",
                        memory.shared_input_bytes
                    ));
                }
                DescribeUnitResult::Counts(counts)
            }
            Err(reason) => {
                for label in ["branches", rows, "state bytes"] {
                    lines.push(format!(
                        "{prefix}{label}: unavailable ({})",
                        reason.as_ref()
                    ));
                }
                DescribeUnitResult::Refused(reason)
            }
        };
        Self {
            unit,
            owner,
            result,
            lines,
        }
    }
}
