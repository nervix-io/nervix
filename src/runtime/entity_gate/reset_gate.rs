//! The gate that a WASM state reset keeps closed for one processor unit, as that unit sees it.
//!
//! Layer: data plane.
//! - **Owns.** Which hold on this node is the gate of the reset that reached a unit, how much the
//!   relays behind it keep for the unit, and the wait until it opens.
//! - **Depends on.** The node's registered gate operations and its relay boundaries.
//! - **Must not know.** What a unit does with its input while the gate is closed, or how a reset
//!   goes on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only looks up a hold this node registered and the relays it closed"
    )
)]

use super::*;

/// The gate a WASM state reset keeps closed for one processor unit while the reset goes on.
pub(in crate::runtime) struct WasmStateResetGate {
    operation: Arc<EntityGateOperation>,
    #[cfg(test)]
    capacity: usize,
}

impl WasmStateResetGate {
    /// The most batches the closed relays keep for the unit together, by their `CAPACITY`. What they
    /// took in before the gate closed still reaches the unit.
    #[cfg(test)]
    pub(in crate::runtime) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Waits until the gate opened: the reset ended, or its time ran out.
    pub(in crate::runtime) async fn until_open(&self) {
        self.operation.wait_until_ended().await;
    }
}

impl Runtime {
    /// The gate a WASM state reset of `reset_scope` keeps closed for `unit` on this node, if one is
    /// closed.
    ///
    /// A unit asks once when the reset reaches it, and once more when the gate it knows opened: the
    /// same reset, asked for again, closes a gate of its own.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a reset that reaches a unit, or whose gate opened, resolves its gate for \
                      the unit once"
        )
    )]
    pub(in crate::runtime) fn wasm_state_reset_gate(
        &self,
        unit: &DomainNodeUnitRef,
        reset_scope: WasmStateResetScope,
    ) -> Option<WasmStateResetGate> {
        let purpose = EntityGatePurpose::WasmStateReset(reset_scope);
        let operation = self.operation_over(unit, |scope| scope.purpose == purpose)?;
        #[cfg(test)]
        let capacity = {
            let mut capacity = 0_usize;
            for relay in operation.scope().relays.iter() {
                let relay = DomainNodeRef::node_in(
                    unit.entity.domain.clone(),
                    ModelKind::Relay,
                    relay.clone(),
                );
                let Some(fanout) = self.inner.relay_boundary_fanouts.get(&relay) else {
                    continue;
                };
                capacity = capacity
                    .checked_add(fanout.shared().capacity().get())
                    .assured("the relays of one processor cannot keep usize::MAX batches");
            }
            capacity
        };
        Some(WasmStateResetGate {
            operation,
            #[cfg(test)]
            capacity,
        })
    }
}
