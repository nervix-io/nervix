//! The states a scheduled node keeps that its replicas copy, as the runtime stores them.
//!
//! Layer: data plane.
//! - **Owns.** Mapping the states a scheduled node declares it keeps to the runtime state kinds
//!   this node stores and its replicas copy, for forced recovery, handoff and replica polling.
//! - **Depends on.** The node's declared states and the runtime state kind each replicated state
//!   is stored as.
//! - **Must not know.** How a state is saved, transferred, recovered or restored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    /// The states `node` keeps that a replica keeps a copy of, each with the runtime state kind
    /// it is stored as, in component order.
    pub(in crate::runtime) fn replicated_states(
        node: &ExecutionNode,
    ) -> Vec<(OwnershipStateComponent, RuntimeStateKind)> {
        let mut replicated = Vec::new();
        for component in node.ownership_state_components() {
            if let Some(state) = RuntimeStateKind::of_component(component) {
                replicated.push((component, state));
            }
        }
        replicated
    }

    /// The state `node` keeps per branch that a replica keeps a copy of, with the runtime state
    /// kind it is stored as: none for a node that keeps no such state. A kind declares at most one,
    /// and its branch lifecycle names the branches it is kept for.
    pub(super) fn replicated_branch_state(
        node: &ExecutionNode,
    ) -> Option<(OwnershipStateComponent, RuntimeStateKind)> {
        for (component, state) in Self::replicated_states(node) {
            if state.is_branch_local() {
                return Some((component, state));
            }
        }
        None
    }
}
