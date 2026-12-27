//! The wait until planned moves let go of the graph nodes they hold on this node.
//!
//! Layer: data plane.
//! - **Owns.** Which registered holds a question about graph nodes waits for, and when each of them
//!   stands in nobody's way any more.
//! - **Depends on.** The registry of holds, and the engagement and the lease of each hold.
//! - **Must not know.** Who asks, which move keeps a hold, or how that move ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "only observes the holds this node registered"),
    nervix::context(
        lifecycle,
        reason = "a coordinator's question reads the registry of planned moves once"
    )
)]

use super::*;

impl EntityGateOperation {
    /// Resolves once this hold holds nothing any more, or once it is known never to hold anything.
    async fn wait_until_let_go(&self) {
        // An engagement that fails leaves the registry without the end of a lease.
        if self.wait_until_held().await.is_ok() {
            self.wait_until_ended().await;
        }
    }
}

impl Runtime {
    /// Resolves once every planned move that holds a unit of `graph_nodes` on this node as this
    /// wait begins has let go of it.
    ///
    /// A node refuses to prepare a unit for one move while another holds it, and no committed input
    /// tells when a hold ends: the move that keeps it can have committed long before. A hold counts
    /// from its engagement on, long before its units are drained and frozen for it.
    pub(in crate::runtime) async fn let_planned_moves_end(
        &self,
        domain: &DomainName,
        graph_nodes: &BTreeSet<NodeRef>,
    ) {
        let mut holds = Vec::new();
        for entry in self.inner.entity_gate_holds.iter() {
            let hold = entry.value();
            let scope = hold.scope();
            if scope.purpose != EntityGatePurpose::OwnershipHandoff || &scope.domain != domain {
                continue;
            }
            let held = scope.targets.entities();
            if held.iter().any(|node| graph_nodes.contains(node)) {
                holds.push((entry.key().clone(), hold.clone()));
            }
        }
        holds.sort_by(|(left, _), (right, _)| left.cmp(right));
        for (_, hold) in holds {
            nervix_primitives::task::consume_budget().await;
            hold.wait_until_let_go().await;
        }
    }
}
