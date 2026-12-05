//! A scenario barrier inside a WASM processor unit's preparation of a coordinated state reset.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A one-shot pause after a reset's preparation has stopped a selected branch and
//!   before it builds that branch's fresh guest.
//! - **Depends on.** Typed processor identities and the shared command pause owner.
//! - **Must not know.** How a reset selects, stops, rebuilds or publishes its branches, or what
//!   their guests hold.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns a scenario barrier inside a WASM state reset's preparation"
    )
)]

use nervix_models::{DomainName, DomainNodeRef, NodeRef};

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next preparation of a coordinated state reset of `processor`, once, after it has
    /// stopped a selected branch and before it builds that branch's fresh guest, so a scenario can
    /// observe what the processor's unit does while the preparation is still under way.
    pub fn pause_wasm_state_reset_preparation(&self, processor: DomainNodeRef) {
        self.arm_command_pause(CommandPausePoint::WasmStateResetPreparation(processor));
    }

    pub async fn wait_for_wasm_state_reset_preparation(&self, processor: &DomainNodeRef) {
        self.wait_for_command_pause(&CommandPausePoint::WasmStateResetPreparation(
            processor.clone(),
        ))
        .await;
    }

    pub fn release_wasm_state_reset_preparation(&self, processor: &DomainNodeRef) {
        self.release_command_pause(&CommandPausePoint::WasmStateResetPreparation(
            processor.clone(),
        ));
    }

    pub(crate) async fn pause_wasm_state_reset_preparation_if_armed(
        &self,
        domain: &DomainName,
        processor: &NodeRef,
    ) {
        self.pause_command_if_armed(CommandPausePoint::WasmStateResetPreparation(
            processor.in_domain(domain),
        ))
        .await;
    }
}
