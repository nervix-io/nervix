//! The counts a description shows for each unit, whichever kind of state the unit keeps.
//!
//! Layer: control plane.
//! - **Owns.** What the counts of an entity are planned by, asking a unit's owner for them, waiting
//!   for an owner that has yet to install the unit, what a node checks before it counts a unit it
//!   was asked for, and the lines that show the counts.
//! - **Depends on.** The committed schedule, the revision barrier, the count messages between nodes
//!   and typed outcomes.
//! - **Must not know.** How any kind of state is held or measured, or the order a description's
//!   parts are written in.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use std::{collections::BTreeSet, future::Future};

use nervix_client_wire::DescribeUnitResult;
use nervix_consensus::ConsensusRuntimeState;
use nervix_interconnect::{InterconnectRequest, StateCountBasis, StateCountsResponse};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeName, DomainName, NodeRef, NodeUnitRef, PlacedNode,
    ScheduledDomain, StateInspectionCounts, StateInspectionRejection, StatePartitioning, Unit,
};

use super::{describe_stream::UnitSummary, inspection_pages::inspection_refusal};
use crate::application::session_service::SessionServiceImpl;

/// One unit a node is asked to count.
pub(super) struct CountedUnit<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) entity: &'a NodeRef,
    pub(super) unit: Unit,
    /// What the reader planned the count by.
    pub(super) basis: &'a StateCountBasis,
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

/// An entity whose units are counted, as one committed state has it.
pub(super) struct CountedEntity<'a> {
    pub(super) domain: &'a ScheduledDomain,
    pub(super) placed: PlacedNode<'a>,
    pub(super) basis: StateCountBasis,
}

impl<'a> CountedEntity<'a> {
    /// What the committed `state` says of `entity`, or nothing when it gives no node the entity.
    pub(super) fn of(
        state: &'a ConsensusRuntimeState,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> Option<Self> {
        let domain = state.schedule.domain(domain)?;
        let placed = domain.node(entity)?;
        let partitioning = StatePartitioning::of(
            placed.node.resolved_parametrization.as_ref(),
            &domain.schedule.partition_epochs,
        );
        Some(Self {
            domain,
            placed,
            basis: StateCountBasis {
                control_revision: state.revision,
                schema: placed.node.schema_fingerprint,
                partitioning,
            },
        })
    }
}

impl SessionServiceImpl {
    /// Refuses a count this node cannot give: another process was asked for it, the unit runs
    /// elsewhere, or this node has yet to apply the committed state the reader planned by or to
    /// install the unit as the state it has applied places it. A later state than the reader's
    /// serves as well while the entity keeps the same state, divided in the same way.
    pub(super) async fn check_counted_unit(
        &self,
        counted: CountedUnit<'_>,
    ) -> Result<(), StateInspectionRejection> {
        let CountedUnit {
            domain,
            entity,
            unit,
            basis,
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
        if state.revision < basis.control_revision {
            return Err(StateInspectionRejection::NotReady);
        }
        let applied = CountedEntity::of(&state, domain, entity)
            .ok_or(StateInspectionRejection::UnknownEntity)?;
        if applied.basis.schema != basis.schema || applied.basis.partitioning != basis.partitioning
        {
            return Err(StateInspectionRejection::NotReady);
        }
        let node = applied.placed;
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

    /// What `count` answers. When a node of `owners` was not ready to answer, `count` runs once
    /// more after those nodes have installed the committed state of `revision`, and what it answers
    /// then stands.
    ///
    /// A node applies a committed state before it has installed all of it, and may need the memory
    /// and the streams of a count for that. So `count` keeps neither once it has answered, and the
    /// wait holds nothing. Like every wait of a description it has no limit of its own. It ends when
    /// every node of `owners` that lives has installed the state, or when one of them could not.
    pub(super) async fn counted_once_installed<T, F, Fut>(
        &self,
        owners: &BTreeSet<ClusterNodeName>,
        revision: u64,
        count: F,
    ) -> Result<T, StateInspectionRejection>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, StateInspectionRejection>>,
    {
        let counted = count().await;
        let Err(StateInspectionRejection::NotReady) = counted else {
            return counted;
        };
        let installed = self
            .barrier_node()
            .wait_until_runtime_revision_prepared_on(owners, revision)
            .await;
        if let Err(incomplete) = installed {
            let error = incomplete.preparation_error(revision);
            tracing::debug!(
                error = %format_args!("{error:#}"),
                "a node that is asked to count again could not install the committed state"
            );
        }
        count().await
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
