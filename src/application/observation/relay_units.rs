//! Observing partitioned runtime nodes and materialized relays at their unit owners.
//!
//! Layer: control plane.
//!
//! - **Owns.** Gathering DESCRIBE metrics from every partition owner, and a materialized relay's
//!   state from wherever each of its units is held.
//! - **Depends on.** The schedule's unit placements, the runtime's local and remote materialized
//!   reads, and the describe requests its parent module sends.
//! - **Must not know.** How a unit's owner routes, buffers or applies its batches.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_models::{DomainName, ModelKind, ModelName, NodeSchedule};

use super::{super::session_service::SessionServiceImpl, ObservationError};

impl SessionServiceImpl {
    /// Metrics gathered once per distinct owner. Each owner reports only the units it executes,
    /// including when it also keeps replicas of sibling units.
    pub(super) async fn describe_partitioned_metrics(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        node: &NodeSchedule,
    ) -> error_stack::Result<Vec<String>, ObservationError> {
        let local_node_id = self.inner.consensus.local_node_id();
        let mut metrics = Vec::new();
        for owner in node.placed().execution_nodes() {
            nervix_primitives::task::consume_budget().await;
            let owned = if &owner == local_node_id {
                self.local_metrics(domain, kind, identifier)
            } else {
                self.remote_metrics(domain, kind, identifier, &owner)
                    .await?
            };
            metrics.extend(owned);
        }
        Ok(metrics)
    }
}
